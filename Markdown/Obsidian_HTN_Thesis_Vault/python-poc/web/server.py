"""
Minimal local web UI for the SEAD HTN (sead_htn.py).

    python3 web/server.py          # then open http://127.0.0.1:8000

The HTN tree, plan and execution live-track one worker (TRACK_WORKER,
default worker-1): its plans (plan_result) and its step-by-step simulated
execution (sead/workers/<id>/execution) are pushed to the browser over
/api/live, whether the input task came from the dispatcher or from a
scenario run in the UI. Without MQTT (MQTT_HOST unset or paho missing) the
web server plans and executes locally instead.

Endpoints:
    GET  /                        the UI (index.html)
    GET  /api/scenarios           scenario list with initial states
    POST /api/run                 {"scenario": KEY} -> input_task (or local plan)
    GET  /api/view[?request_id=]  tracked worker's result for a request
                                  (default: its latest), incl. tree
    GET  /api/workers             workers, dispatcher status, tracked worker
    POST /api/dispatcher          {"action": "start" | "stop"} or
                                  {"action": "loop", "enabled": bool} -> dispatcher/control
    POST /api/config              {"demo": bool} -> system/config
                                  (retained; read by every component)
    POST /api/fault               {"worker": ID} -> inject a "hang" fault (testing);
                                  the UI's fault panel targets FAULT_WORKER (worker-2)
    GET  /api/live                Server-Sent Events: the tracked worker's
                                  plans ("plan") and execution steps ("exec")
"""

import json
import os
import queue
import sys
import threading
import time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import sead_htn                      # noqa: E402  (registers the domain)
from sead_htn import gtpyhop         # noqa: E402
from planner import plan_request, execute_plan                 # noqa: E402
from protocol import (TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT,    # noqa: E402
                      TOPIC_EXECUTION, TOPIC_VOTER_EVENTS, TOPIC_VOTER_ONLINE,
                      TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY, TOPIC_CONFIG, CONFIG,
                      DEMO, apply_config, topic_fault, TOPIC_RULE_CHECK, TOPIC_RULES,
                      make_input_task, state_to_dict)

try:
    import paho.mqtt.client as mqtt
except ImportError:                  # MQTT is optional when run locally
    mqtt = None

gtpyhop.verbose = 0
TRACK_WORKER = os.environ.get('TRACK_WORKER', 'worker-1')
LOCAL_STEP_DELAY = float(os.environ.get('EXEC_STEP_DELAY', '1.0'))  # offline mode
FAULT_WORKER = os.environ.get('FAULT_WORKER', 'worker-2')          # fault panel target
MONITOR_TIMEOUT = float(os.environ.get('MONITOR_TIMEOUT', '5.0'))  # shown in fault panel
###############################################################################
# Worker monitor: subscribes to the workers' heartbeat and status topics.

WORKERS = {}                 # worker_id -> {'status', 'last', 'seen', 'monitor'}
MQTT_STATE = {'enabled': False, 'connected': False}
MQTT_CLIENT = None
DISPATCHER = {'status': None}            # last retained dispatcher/status
RESULTS = {}                 # request_id -> {worker_id: {'success', 'tasks'}}
REQUESTS = {}                # request_id -> input_task message
TRACKED = {}                 # request_id -> plan_result of the tracked worker
TRACK = {'latest': None}     # request_id of the tracked worker's latest result
EXECS = {}                   # request_id -> tracked worker's execution events
VOTES = {}                   # request_id -> latest voter state (voter/events)
VOTER = {'online': None}     # voter/online
RULECHECKS = {}              # request_id -> latest dispatcher rule-check state
RULESET = {'pairs': None}    # dispatcher/rules (retained)
SYSTEM = {'state': 'ready', 'failed_node': None, 'log': []}   # failure handling


# Fault injection on FAULT_WORKER, phase by phase:
# idle -> hung -> detected (monitor) -> restarting -> recovered
FAULT = {'worker': FAULT_WORKER, 'phase': 'idle', 'history': []}


def fault_phase(phase, message, reset=False):
    if reset:
        FAULT['history'] = []
    if phase:
        FAULT['phase'] = phase
    FAULT['history'] = FAULT['history'] + [{'phase': phase or FAULT['phase'],
                                            'message': message, 'ts': time.time()}]


def system_event(state, message, failed_node=None):
    SYSTEM['state'] = state
    if failed_node is not None:
        SYSTEM['failed_node'] = failed_node
    SYSTEM['log'] = (SYSTEM['log'] + [{'ts': time.time(), 'message': message}])[-12:]
    broadcast('system', SYSTEM)
SUBSCRIBERS = set()          # one queue per open /api/live stream
LOCK = threading.Lock()
MAX_ENTRIES = 200


def _put(d, key, value):
    """Insert into a bounded dict (oldest entries dropped)."""
    with LOCK:
        d[key] = value
        while len(d) > MAX_ENTRIES:
            d.pop(next(iter(d)))


def broadcast(event, data):
    """Push an event to every open /api/live stream."""
    for q in list(SUBSCRIBERS):
        q.put((event, data))


def store_result(result):
    _put(RESULTS, result['request_id'],
         dict(RESULTS.get(result['request_id'], {}),
              **{result['worker_id']: {'success': result['success'],
                                       'tasks': len(result['plan'])}}))
    if result['worker_id'] in (TRACK_WORKER, 'local'):
        _put(TRACKED, result['request_id'], result)
        TRACK['latest'] = result['request_id']
        broadcast('plan', view(result['request_id']))


def store_exec(ev):
    """One execution step of the tracked worker."""
    with LOCK:
        events = EXECS.get(ev['request_id'], [])
    _put(EXECS, ev['request_id'], events + [ev])
    broadcast('exec', ev)


def run_locally(task):
    """Offline mode (no MQTT): plan and execute in this process."""
    result = plan_request(task, 'local')
    store_result(result)

    def emit(event, **fields):
        store_exec(dict(request_id=task['request_id'], worker_id='local',
                        event=event, ts=time.time(), **fields))
    LOCAL_EXEC['cancel'].set()
    cancel = LOCAL_EXEC['cancel'] = threading.Event()
    threading.Thread(target=execute_plan, daemon=True,
                     args=(task, [tuple(a) for a in result['plan']],
                           LOCAL_STEP_DELAY, emit, cancel)).start()


LOCAL_EXEC = {'cancel': threading.Event()}


def view(request_id):
    """Everything the UI shows for one request: the input (scenario, initial
    state) and the tracked worker's answer (plan, hashes, tree)."""
    with LOCK:
        result = TRACKED.get(request_id)
        task = REQUESTS.get(request_id)
        execution = list(EXECS.get(request_id, []))
        vote = VOTES.get(request_id)
        rule_check = RULECHECKS.get(request_id)
    if result is None:
        return None
    scenario = result.get('scenario')
    if task is None and scenario in sead_htn.SCENARIOS:
        # input_task sent before this web server started: the scenario
        # definition is deterministic, so rebuild the same input.
        task = make_input_task(request_id, scenario, result.get('source'))
    sc = sead_htn.SCENARIOS.get(scenario, {})
    return {
        'request_id': request_id,
        'source': result.get('source') or (task or {}).get('source'),
        'worker_id': result['worker_id'],
        'scenario': scenario,
        'title': sc.get('title', scenario),
        'mission': (task or {}).get('mission', []),
        'state': (task or {}).get('state', {}),
        'events': sc.get('events', []),
        'success': result['success'],
        'plan': result['plan'],
        'hashes': result['hashes'],
        'tree': result['tree'],
        'planning_ms': result.get('planning_ms'),
        'execution': execution,
        'vote': vote,
        'rule_check': rule_check,
    }


def start_worker_monitor():
    host = os.environ.get('MQTT_HOST')
    if not host or mqtt is None:
        return
    port = int(os.environ.get('MQTT_PORT', '1883'))
    MQTT_STATE['enabled'] = True
    global MQTT_CLIENT
    client = MQTT_CLIENT = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='sead-web')

    def on_connect(c, userdata, flags, reason_code, properties):
        MQTT_STATE['connected'] = not reason_code.is_failure
        c.subscribe([('sead/workers/+/heartbeat', 0), ('sead/workers/+/status', 1),
                     ('sead/monitor/+', 1), ('dispatcher/status', 1),
                     (TOPIC_PLAN_RESULT, 1), (TOPIC_INPUT_TASK, 1),
                     (TOPIC_EXECUTION, 1), (TOPIC_VOTER_EVENTS, 1),
                     (TOPIC_VOTER_ONLINE, 1), (TOPIC_NODE_FAILURE, 1),
                     (TOPIC_SYSTEM_READY, 1), (TOPIC_CONFIG, 1), (TOPIC_RULE_CHECK, 1),
                     (TOPIC_RULES, 1)])

    def on_disconnect(c, userdata, flags, reason_code, properties):
        MQTT_STATE['connected'] = False

    def on_message(c, userdata, msg):
        if msg.topic in (TOPIC_RULE_CHECK, TOPIC_RULES):
            try:
                data = json.loads(msg.payload)
            except ValueError:
                return
            if msg.topic == TOPIC_RULES:
                RULESET['pairs'] = data
            else:
                _put(RULECHECKS, data['request_id'], data)
                broadcast('rule', data)
            return
        if msg.topic == TOPIC_CONFIG:
            try:
                apply_config(msg.payload)
            except ValueError:
                return
            broadcast('config', config_snapshot())
            return
        if msg.topic in (TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY):
            try:
                data = json.loads(msg.payload)
            except ValueError:
                return
            if msg.topic == TOPIC_NODE_FAILURE:
                node = data.get('node', '?')
                w = WORKERS.setdefault(node, {'status': None, 'last': None,
                                              'seen': None, 'monitor': None})
                w['monitor'] = 'failed'
                if node == FAULT_WORKER:
                    fault_phase('detected', f'monitor: no heartbeat for {MONITOR_TIMEOUT:g} s -> '
                                f'restart signal + node failure broadcast')
                system_event('suspended', f'node failure: {node} ({data.get("reason")}); '
                             f'restart signal sent, all components suspended', node)
            else:
                if FAULT['phase'] in ('detected', 'restarting'):
                    fault_phase(None, 'voter restarted: system ready, components resume')
                system_event('ready', f'system ready: {data.get("reason")}; resuming')
            return
        if msg.topic == TOPIC_VOTER_ONLINE:
            VOTER['online'] = msg.payload.decode()
            return
        if msg.topic == TOPIC_VOTER_EVENTS:
            try:
                vote = json.loads(msg.payload)
            except ValueError:
                return
            _put(VOTES, vote['request_id'], vote)
            broadcast('vote', vote)
            return
        if msg.topic in ('dispatcher/status', TOPIC_PLAN_RESULT, TOPIC_INPUT_TASK):
            try:
                data = json.loads(msg.payload)
            except ValueError:
                return
            if msg.topic == 'dispatcher/status':
                DISPATCHER['status'] = data
            elif msg.topic == TOPIC_INPUT_TASK:
                _put(REQUESTS, data['request_id'], data)
            else:
                store_result(data)
            return
        parts = msg.topic.split('/')
        if parts[-1] == 'execution':       # sead/workers/<id>/execution
            if parts[2] == TRACK_WORKER:
                try:
                    store_exec(json.loads(msg.payload))
                except (ValueError, KeyError):
                    pass
            return
        if parts[1] == 'monitor':          # sead/monitor/worker_failed|recovered
            try:
                ev = json.loads(msg.payload)
            except ValueError:
                return
            w = WORKERS.setdefault(ev['worker_id'], {'status': None, 'last': None,
                                                     'seen': None, 'monitor': None})
            w['monitor'] = 'failed' if parts[2] == 'worker_failed' else 'ok'
            if parts[2] == 'worker_recovered':
                if ev['worker_id'] == FAULT_WORKER and FAULT['phase'] != 'idle':
                    fault_phase('recovered', f'{FAULT_WORKER} back: heartbeat resumed (seq 0)')
                system_event(SYSTEM['state'], f'{ev["worker_id"]} recovered: heartbeat resumed')
            return
        _, _, wid, kind = parts
        w = WORKERS.setdefault(wid, {'status': None, 'last': None, 'seen': None,
                                     'monitor': None})
        if kind == 'status':
            w['status'] = msg.payload.decode()
            if (wid == FAULT_WORKER and w['status'] == 'offline'
                    and FAULT['phase'] in ('hung', 'detected')):
                fault_phase('restarting', f'{wid} exited; Docker restarts the container')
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


def config_snapshot():
    return dict(CONFIG, demo_delays=DEMO)


def workers_snapshot():
    now = time.time()
    return {'mqtt': MQTT_STATE,
            'workers': [{'id': wid, 'status': w['status'], 'monitor': w['monitor'],
                         'seq': (w['last'] or {}).get('seq'),
                         'uptime_s': (w['last'] or {}).get('uptime_s'),
                         'age_s': round(now - w['seen'], 1) if w['seen'] else None}
                        for wid, w in sorted(WORKERS.items())],
            'dispatcher': dispatcher_snapshot(),
            'voter': VOTER['online'],
            'system': SYSTEM,
            'config': config_snapshot(),
            'rule_set': RULESET['pairs'],
            'fault': dict(FAULT, monitor_timeout=MONITOR_TIMEOUT),
            'tracked': {'worker_id': TRACK_WORKER if MQTT_STATE['enabled'] else 'local',
                        'latest': TRACK['latest']}}


def dispatcher_snapshot():
    st = DISPATCHER['status']
    if st is None:
        return None
    st = dict(st)
    with LOCK:
        st['responses'] = {d['request_id']: RESULTS.get(d['request_id'], {})
                           for d in st.get('dispatched', [])}
        st['votes'] = {d['request_id']: (VOTES.get(d['request_id']) or {}).get('state')
                       for d in st.get('dispatched', [])}
        st['rules'] = {d['request_id']: (RULECHECKS.get(d['request_id']) or {}).get('state')
                       for d in st.get('dispatched', [])}
    return st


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
                                   'state': state_to_dict(s['state']()),
                                   'events': s['events']}
                                  for k, s in sead_htn.SCENARIOS.items()]})
            elif url.path == '/api/view':
                rid = q.get('request_id') or TRACK['latest']
                v = view(rid) if rid else None
                self._json(v if v else {'pending': True, 'request_id': rid})
            elif url.path == '/api/workers':
                self._json(workers_snapshot())
            elif url.path == '/api/live':
                self._live()
            else:
                self._json({'error': 'not found'}, 404)
        except (KeyError, ValueError) as e:
            self._json({'error': f'bad request: {e}'}, 400)

    def do_POST(self):
        url = urlparse(self.path)
        try:
            length = int(self.headers.get('Content-Length', 0))
            body = json.loads(self.rfile.read(length) or b'{}')
        except ValueError:
            return self._json({'error': 'invalid JSON'}, 400)
        if url.path == '/api/run':
            return self._run(body.get('scenario'))
        if url.path == '/api/config':
            changes = {k: bool(body[k]) for k in CONFIG if k in body}
            if not changes:
                return self._json({'error': f'expected one of {list(CONFIG)}'}, 400)
            if MQTT_CLIENT is None or not MQTT_STATE['connected']:
                return self._json({'error': 'MQTT broker not connected'}, 503)
            new = dict(CONFIG, **changes)
            MQTT_CLIENT.publish(TOPIC_CONFIG, json.dumps(new), qos=1, retain=True)
            return self._json({'ok': True, 'config': new})
        if url.path == '/api/fault':
            worker = body.get('worker')
            if worker not in WORKERS:
                return self._json({'error': f'unknown worker {worker!r}'}, 400)
            if MQTT_CLIENT is None or not MQTT_STATE['connected']:
                return self._json({'error': 'MQTT broker not connected'}, 503)
            MQTT_CLIENT.publish(topic_fault(worker), 'hang', qos=1)
            if worker == FAULT_WORKER:
                fault_phase('hung', f'fault injected: {worker} hangs (no heartbeats, no planning)',
                            reset=True)
            system_event(SYSTEM['state'], f'fault injected: {worker} hangs')
            return self._json({'ok': True, 'worker': worker, 'fault': 'hang'})
        if url.path != '/api/dispatcher':
            return self._json({'error': 'not found'}, 404)
        action = body.get('action')
        if action not in ('start', 'stop', 'loop'):
            return self._json({'error': 'action must be "start", "stop" or "loop"'}, 400)
        if MQTT_CLIENT is None or not MQTT_STATE['connected']:
            return self._json({'error': 'MQTT broker not connected'}, 503)
        command = action if action != 'loop' else ('loop on' if body.get('enabled') else 'loop off')
        MQTT_CLIENT.publish('dispatcher/control', command, qos=1)
        self._json({'ok': True, 'command': command})

    def _live(self):
        """Server-Sent Events stream of the tracked worker's activity. Starts
        with "hello" (tracked worker + its latest request incl. execution so
        far), then "plan" for every new plan and "exec" for every execution
        step."""
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Cache-Control', 'no-cache')
        self.end_headers()
        q = queue.Queue()
        SUBSCRIBERS.add(q)
        try:
            latest = TRACK['latest']
            self._sse('hello', {'worker_id': TRACK_WORKER if MQTT_STATE['enabled'] else 'local',
                                'view': view(latest) if latest else None,
                                'system': SYSTEM, 'config': config_snapshot()})
            while True:
                try:
                    event, data = q.get(timeout=15)
                except queue.Empty:
                    self.wfile.write(b': keep-alive\n\n')
                    self.wfile.flush()
                    continue
                self._sse(event, data)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            SUBSCRIBERS.discard(q)

    def _sse(self, event, data):
        self.wfile.write(f'event: {event}\ndata: {json.dumps(data)}\n\n'.encode())
        self.wfile.flush()

    def _run(self, key):
        """Run a scenario: publish it as an input_task (the tracked worker's
        answer then appears in /api/view), or plan locally without MQTT."""
        if key not in sead_htn.SCENARIOS:
            return self._json({'error': f'unknown scenario {key!r}'}, 400)
        request_id = f'web-{int(time.time() * 1000)}'
        task = make_input_task(request_id, key, 'web')
        _put(REQUESTS, request_id, task)
        if not MQTT_STATE['enabled']:
            self._json({'request_id': request_id, 'worker_id': 'local'})
            return run_locally(task)
        if MQTT_CLIENT is None or not MQTT_STATE['connected']:
            return self._json({'error': 'MQTT broker not connected'}, 503)
        MQTT_CLIENT.publish(TOPIC_INPUT_TASK, json.dumps(task), qos=1)
        self._json({'request_id': request_id, 'worker_id': TRACK_WORKER})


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
