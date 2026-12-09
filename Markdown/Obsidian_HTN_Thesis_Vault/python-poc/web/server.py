"""
Minimal local web UI for the SEAD HTN (sead_htn.py).

    python3 web/server.py          # then open http://127.0.0.1:8000

Standard library only. Endpoints:
    GET /                         the UI (index.html)
    GET /api/scenarios            scenario list with initial states
    GET /api/plan?scenario=KEY    plan + decomposition tree
    GET /api/workers              worker heartbeats received over MQTT
    GET /api/execute?scenario=KEY&delay=SECONDS
                                  live execution as Server-Sent Events
"""

import json
import os
import sys
import time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import sead_htn                      # noqa: E402  (registers the domain)
from sead_htn import gtpyhop         # noqa: E402
from task_hash import hash_plan      # noqa: E402

try:
    import paho.mqtt.client as mqtt
except ImportError:                  # MQTT is optional when run locally
    mqtt = None

gtpyhop.verbose = 0
DOMAIN = gtpyhop.current_domain
ACTIONS = DOMAIN._action_dict
METHODS = {k: v for k, v in DOMAIN._task_method_dict.items()
           if not k.startswith('_verify')}


###############################################################################
# Helpers

def state_dict(state):
    return {k: v for k, v in vars(state).items() if k != '__name__'}


def precondition(method):
    doc = (method.__doc__ or '').strip()
    return doc[4:].strip() if doc.startswith('pre:') else doc


class _Probe:
    """Fake state where every lookup returns `value`. Used only to discover a
    method's subtask *names* for the static HTN view, independent of whether
    the method applies in the current state."""
    def __init__(self, value):
        self._v = value

    def __getattr__(self, name):
        v = self._v
        return type('D', (), {'__getitem__': lambda self, k: v})()


def template(task_name, seen=()):
    """Static HTN structure below a task (names only)."""
    if task_name in ACTIONS:
        return {'type': 'action', 'name': task_name, 'args': [], 'status': 'unused'}
    node = {'type': 'task', 'name': task_name, 'args': [], 'methods': []}
    if task_name in seen:
        return node
    for m in METHODS.get(task_name, []):
        subs = None
        for probe in (_Probe(True), _Probe(False)):
            try:
                subs = m(probe, 'x', 'y')
            except Exception:
                subs = None
            if subs:
                break
        node['methods'].append({
            'name': m.__name__, 'pre': precondition(m), 'status': 'unused',
            'children': [template(t[0], seen + (task_name,)) for t in (subs or [])],
        })
    return node


###############################################################################
# Planner that records the decomposition tree.
# Same algorithm as GTPyhop's seek_plan for tasks/actions (depth-first,
# methods tried in declaration order, backtracking on failure), but written
# as generators so the chosen decomposition can be returned as a tree.
# The resulting plan is cross-checked against gtpyhop.find_plan below.

def _refine(state, task):
    name, args = task[0], list(task[1:])
    if name in ACTIONS:
        ns = ACTIONS[name](state.copy(), *args)
        if ns:
            yield ns, [task], {'type': 'action', 'name': name, 'args': args,
                               'status': 'planned'}
        return
    attempts = []
    for m in METHODS[name]:
        subs = m(state, *args)
        if subs is None or subs is False:
            attempts.append((m, 'not_applicable', None))
            continue
        found = False
        for ns, plan, children in _seq(state, subs):
            found = True
            methods = [{'name': mm.__name__, 'pre': precondition(mm), 'status': st,
                        'children': template(name)['methods'][i]['children']}
                       for i, (mm, st, _) in enumerate(attempts)]
            methods.append({'name': m.__name__, 'pre': precondition(m),
                            'status': 'chosen', 'children': children})
            rest = METHODS[name][len(attempts) + 1:]
            tmpl = template(name)['methods']
            for mm in rest:
                idx = METHODS[name].index(mm)
                methods.append({'name': mm.__name__, 'pre': precondition(mm),
                                'status': 'untried', 'children': tmpl[idx]['children']})
            yield ns, plan, {'type': 'task', 'name': name, 'args': args,
                             'methods': methods}
        if not found:
            attempts.append((m, 'failed', None))


def _seq(state, tasks):
    if not tasks:
        yield state, [], []
        return
    for s1, p1, n1 in _refine(state, tasks[0]):
        for s2, p2, n2 in _seq(s1, tasks[1:]):
            yield s2, p1 + p2, [n1] + n2


def plan_with_tree(state, mission):
    for _, plan, nodes in _seq(state, mission):
        step = 0

        def number(n):
            nonlocal step
            if n['type'] == 'action':
                if n['status'] == 'planned':
                    n['step'] = step
                    step += 1
            else:
                for m in n['methods']:
                    for c in m['children']:
                        if m['status'] == 'chosen':
                            number(c)
        for n in nodes:
            number(n)
        return plan, nodes

    # No plan: show why at the top level.
    nodes = []
    for task in mission:
        t = template(task[0])
        t['args'] = list(task[1:])
        for m, tm in zip(METHODS.get(task[0], []), t['methods']):
            subs = m(state, *task[1:])
            tm['status'] = 'not_applicable' if subs in (None, False) else 'failed'
        nodes.append(t)
    return False, nodes


def make_plan(key):
    sc = sead_htn.SCENARIOS[key]
    mission = sead_htn.mission_of(sc)
    plan, tree = plan_with_tree(sc['state'](), mission)
    reference = gtpyhop.find_plan(sc['state'](), mission)
    assert plan == reference, f'tree planner {plan} != gtpyhop {reference}'
    return plan, tree


###############################################################################
# Worker monitor: subscribes to the workers' heartbeat and status topics.

WORKERS = {}                 # worker_id -> {'status', 'last', 'seen', 'monitor'}
MQTT_STATE = {'enabled': False, 'connected': False}


def start_worker_monitor():
    host = os.environ.get('MQTT_HOST')
    if not host or mqtt is None:
        return
    port = int(os.environ.get('MQTT_PORT', '1883'))
    MQTT_STATE['enabled'] = True
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='sead-web')

    def on_connect(c, userdata, flags, reason_code, properties):
        MQTT_STATE['connected'] = not reason_code.is_failure
        c.subscribe([('sead/workers/+/heartbeat', 0), ('sead/workers/+/status', 1),
                     ('sead/monitor/+', 1)])

    def on_disconnect(c, userdata, flags, reason_code, properties):
        MQTT_STATE['connected'] = False

    def on_message(c, userdata, msg):
        parts = msg.topic.split('/')
        if parts[1] == 'monitor':          # sead/monitor/worker_failed|recovered
            try:
                ev = json.loads(msg.payload)
            except ValueError:
                return
            w = WORKERS.setdefault(ev['worker_id'], {'status': None, 'last': None,
                                                     'seen': None, 'monitor': None})
            w['monitor'] = 'failed' if parts[2] == 'worker_failed' else 'ok'
            return
        _, _, wid, kind = parts
        w = WORKERS.setdefault(wid, {'status': None, 'last': None, 'seen': None,
                                     'monitor': None})
        if kind == 'status':
            w['status'] = msg.payload.decode()
        elif kind == 'heartbeat':
            try:
                w['last'] = json.loads(msg.payload)
            except ValueError:
                return
            w['seen'] = time.time()
            w['status'] = 'online'

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect_async(host, port, keepalive=10)
    client.loop_start()


def workers_snapshot():
    now = time.time()
    return {'mqtt': MQTT_STATE,
            'workers': [{'id': wid, 'status': w['status'], 'monitor': w['monitor'],
                         'seq': (w['last'] or {}).get('seq'),
                         'uptime_s': (w['last'] or {}).get('uptime_s'),
                         'age_s': round(now - w['seen'], 1) if w['seen'] else None}
                        for wid, w in sorted(WORKERS.items())]}


###############################################################################
# HTTP

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        try:
            if url.path == '/':
                with open(os.path.join(HERE, 'index.html'), 'rb') as f:
                    body = f.read()
                self.send_response(200)
                self.send_header('Content-Type', 'text/html; charset=utf-8')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif url.path == '/api/scenarios':
                self._json({
                    'scenarios': [{'key': k, 'title': s['title'],
                                   'description': s['description'],
                                   'mission': [list(t) for t in sead_htn.mission_of(s)],
                                   'state': state_dict(s['state']()),
                                   'events': s['events']}
                                  for k, s in sead_htn.SCENARIOS.items()]})
            elif url.path == '/api/plan':
                plan, tree = make_plan(q['scenario'])
                self._json({'plan': [list(a) for a in plan] if plan else False,
                            'hashes': [h.to_dict() for h in hash_plan(plan)],
                            'tree': tree})
            elif url.path == '/api/workers':
                self._json(workers_snapshot())
            elif url.path == '/api/execute':
                self._execute(q['scenario'], float(q.get('delay', 1.0)))
            else:
                self._json({'error': 'not found'}, 404)
        except (KeyError, ValueError) as e:
            self._json({'error': f'bad request: {e}'}, 400)

    def _execute(self, key, delay):
        """Execute the plan step by step against a simulated world and stream
        each step as a Server-Sent Event."""
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Cache-Control', 'no-cache')
        self.end_headers()

        def send(event, data):
            self.wfile.write(f'event: {event}\ndata: {json.dumps(data)}\n\n'.encode())
            self.wfile.flush()

        sc = sead_htn.SCENARIOS[key]
        plan, _ = make_plan(key)
        world = sc['state']()
        try:
            send('start', {'state': state_dict(world), 'plan': plan or []})
            if not plan:
                send('end', {'status': 'no_plan'})
                return
            for i, action in enumerate(plan):
                send('running', {'step': i, 'action': list(action)})
                time.sleep(delay)
                ns = ACTIONS[action[0]](world.copy(), *action[1:])
                if not ns:
                    send('failed', {'step': i, 'action': list(action),
                                    'state': state_dict(world)})
                    send('end', {'status': 'failed'})
                    return
                world = ns
                send('done', {'step': i, 'action': list(action),
                              'state': state_dict(world)})
                for ev in sc['events']:
                    if ev['after_step'] == i:
                        var, k, v = ev['set']
                        getattr(world, var)[k] = v
                        send('world', {'step': i, 'change': [var, k, v],
                                       'state': state_dict(world)})
            send('end', {'status': 'success'})
        except (BrokenPipeError, ConnectionResetError):
            pass


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    host = os.environ.get('HOST', '127.0.0.1')
    start_worker_monitor()
    server = ThreadingHTTPServer((host, port), Handler)
    print(f'SEAD HTN UI on http://{host}:{port}  (Ctrl+C to stop)', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
