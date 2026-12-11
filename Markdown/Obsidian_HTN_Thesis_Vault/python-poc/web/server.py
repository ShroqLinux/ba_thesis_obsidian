"""
Minimal local web UI for the SEAD HTN (sead_htn.py).

    python3 web/server.py          # then open http://127.0.0.1:8000
                                   # (system diagram: http://127.0.0.1:8001)

The HTN tree, plan and execution live-track one worker (TRACK_WORKER,
default worker-1): its plans (plan_result) and its step-by-step simulated
execution (sead/workers/<id>/execution) are pushed to the browser over
/api/live, whether the input task came from the dispatcher or from a
scenario run in the UI. Without MQTT (MQTT_HOST unset or paho missing) the
web server plans and executes locally instead.

Everything the UI shows (UIState) is derived only from the MQTT messages the
server receives. Every message is also kept in a journal, and every
scenario run, dispatcher run and test case start sets a marker in it; a
recording runs from its marker to the next one (a test case started during
a run stays part of that run). The replay pages rebuild the UI state at the end of each stage of a cycle
(input task sent, planning finished, voter verdict, plans handed to the
dispatcher, rule check finished; see Stager), stepping in both directions.
A test case recording instead stops at every step of the test case, from its
start until the system is back to normal (see TestStager). Replay only: the
live system is never paused or changed by it.

Endpoints:
    GET  /                        the UI (index.html)
    GET  /system                  live architecture diagram (system.html)
    GET  /replay                  replay of the UI        (index.html, replay mode)
    GET  /replay/system           replay of the diagram   (system.html, replay mode)
    GET  /api/system              one status message per component + recent
                                  message flows, for the diagram
    GET  /api/scenarios           scenario list with initial states
    POST /api/run                 {"scenario": KEY} -> input_task (or local plan)
    GET  /api/view[?request_id=]  tracked worker's result for a request
                                  (default: its latest), incl. tree
    GET  /api/workers             workers, dispatcher status, test cases, ...
    POST /api/dispatcher          {"action": "start" | "stop"} or
                                  {"action": "loop", "enabled": bool} -> dispatcher/control
    POST /api/config              {"demo": bool} -> system/config
                                  (retained; read by every component)
    POST /api/reset               full reset: clear test-case faults, restart every
                                  component (system/reset), clear UI state + recordings
    POST /api/test_case           {"case": KEY} -> start a test case (test_cases.py),
                                  {"case": KEY, "action": "end"} -> end it (clear its fault)
    GET  /api/live                Server-Sent Events: the tracked worker's
                                  plans ("plan") and execution steps ("exec")
    GET  /api/replay/state[?since=VERSION]
                                  replay cursor + recordings, and the UI state at
                                  the cursor (workers, view, system)
    POST /api/replay              {"action": "open", "marker": ID} |
                                  {"action": "step", "delta": +-N} |
                                  {"action": "seek", "step": N}
    /api/view, /api/workers and /api/system take ?replay=1 to answer from the
    replay cursor instead of the live state.

On port SYSTEM_PORT (default 8001) "/" is the diagram and "/replay" its replay.
"""

import copy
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
                      TOPIC_VOTER_CONFIRMED,
                      TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY, TOPIC_CONFIG, CONFIG,
                      DEMO, apply_config, TOPIC_RULE_CHECK, TOPIC_RULES,
                      make_input_task, state_to_dict, TOPIC_TEST, TOPIC_MONITOR_STATUS,
                      TOPIC_RESET, topic_fault)
from test_cases import TEST_CASES   # noqa: E402

try:
    import paho.mqtt.client as mqtt
except ImportError:                  # MQTT is optional when run locally
    mqtt = None

gtpyhop.verbose = 0
TRACK_WORKER = os.environ.get('TRACK_WORKER', 'worker-1')
LOCAL_STEP_DELAY = float(os.environ.get('EXEC_STEP_DELAY', '1.0'))  # offline mode
SYSTEM_PORT = int(os.environ.get('SYSTEM_PORT', '8001'))          # diagram page port
# port the browser uses for the diagram (differs from SYSTEM_PORT behind Docker port mapping)
SYSTEM_PUBLIC_PORT = int(os.environ.get('SYSTEM_PUBLIC_PORT', str(SYSTEM_PORT)))
MAIN_PUBLIC_PORT = int(os.environ.get('MAIN_PUBLIC_PORT', '8000'))   # main page, for the back link
MONITOR_TIMEOUT = float(os.environ.get('MONITOR_TIMEOUT', '5.0'))
DIAGRAM_WORKERS = [w.strip() for w in os.environ.get(
    'EXPECTED_WORKERS', 'worker-1,worker-2,worker-3').split(',') if w.strip()]

MQTT_STATE = {'enabled': False, 'connected': False}
MQTT_CLIENT = None
SUBSCRIBERS = set()          # one queue per open /api/live stream
LOCK = threading.RLock()     # guards LIVE, the journal and the markers
MAX_ENTRIES = 200            # per-request history kept in a UIState

_IDLE = {'dispatcher': 'idle: waiting for start', 'monitor': 'waiting for heartbeats',
         'voter': 'ready: waiting for hash sets', 'actor': 'idle: no plan to execute'}


def broadcast(event, data):
    """Push an event to every open /api/live stream."""
    for q in list(SUBSCRIBERS):
        q.put((event, data))


def _short(rid):
    return str(rid)[-6:]


def _parse(payload):
    try:
        return json.loads(payload)
    except (ValueError, TypeError):
        return payload.decode(errors='replace') if isinstance(payload, bytes) else payload


###############################################################################
# UI state: built only from MQTT messages (apply), so it can be rebuilt from
# the journal for the replay.

class UIState:
    def __init__(self, live=False):
        self.live = live                 # the live state pushes /api/live events
        self.now = time.time()           # time of the last applied message
        self.workers = {}                # worker_id -> {'status', 'last', 'seen', 'monitor'}
        self.dispatcher = None           # last dispatcher/status
        self.results = {}                # request_id -> {worker_id: {'success', 'tasks'}}
        self.requests = {}               # request_id -> input_task message
        self.tracked = {}                # request_id -> plan_result of the tracked worker
        self.latest = None               # request_id of the tracked worker's latest result
        self.execs = {}                  # request_id -> tracked worker's execution events
        self.votes = {}                  # request_id -> latest voter state
        self.voter_online = None
        self.rulechecks = {}             # request_id -> latest dispatcher rule-check state
        self.ruleset = None              # dispatcher/rules
        self.system = {'state': 'ready', 'failed_node': None, 'failed': [], 'log': []}
        self.config = dict(CONFIG)
        self.test = {'case': None, 'phase': 'idle', 'history': []}   # last test case run
        # architecture diagram: one status per component, last message per arrow
        self.comps = {name: {'msg': _IDLE.get(name, 'idle: waiting for input task'),
                             'level': 'idle', 'ts': 0}
                      for name in list(_IDLE) + DIAGRAM_WORKERS}
        self.flows = {}

    PER_REQUEST = ('results', 'requests', 'tracked', 'execs', 'votes', 'rulechecks')

    def clone(self, keep=20):
        """Independent copy (for a replay base) with the per-request history
        cut to the newest `keep` requests."""
        c = copy.copy(self)
        for name, value in vars(self).items():
            if name in self.PER_REQUEST:
                value = dict(list(value.items())[-keep:])
            setattr(c, name, copy.deepcopy(value))
        c.live = False
        return c

    # --- helpers ---------------------------------------------------------------

    def _emit(self, event, data):
        if self.live:
            broadcast(event, data)

    def _put(self, d, key, value):
        d[key] = value
        while len(d) > MAX_ENTRIES:
            d.pop(next(iter(d)))

    def _worker(self, wid):
        return self.workers.setdefault(wid, {'status': None, 'last': None,
                                             'seen': None, 'monitor': None})

    def system_event(self, state, message, failed_node=None):
        self.system = dict(self.system, state=state,
                           log=(self.system['log'] + [{'ts': self.now, 'message': message}])[-12:])
        if failed_node is not None:
            self.system['failed_node'] = failed_node
        self._emit('system', self.system)

    def comp(self, name, msg, level='info'):
        self.comps[name] = {'msg': msg, 'level': level, 'ts': self.now}

    def flow(self, name, kind='msg'):
        f = self.flows.get(name)
        if kind == 'heartbeat' and f and f['kind'] == 'failure' and self.now - f['ts'] < 3:
            return                             # keep the failure flash visible
        self.flows[name] = {'ts': self.now, 'kind': kind}

    def store_result(self, result):
        self._put(self.results, result['request_id'],
                  dict(self.results.get(result['request_id'], {}),
                       **{result['worker_id']: {'success': result['success'],
                                                'tasks': len(result['plan'])}}))
        if result['worker_id'] in (TRACK_WORKER, 'local'):
            self._put(self.tracked, result['request_id'], result)
            self.latest = result['request_id']
            self._emit('plan', self.view(result['request_id']))

    def store_exec(self, ev):
        self._put(self.execs, ev['request_id'], self.execs.get(ev['request_id'], []) + [ev])
        self._emit('exec', ev)

    # --- one MQTT message --------------------------------------------------------

    def apply(self, topic, payload, ts):
        self.now = ts
        data = _parse(payload)
        for step in (self._diagram, self._main, self._test_case):
            try:
                step(topic, data, payload)
            except (KeyError, TypeError, IndexError, AttributeError, ValueError):
                pass

    def _main(self, topic, data, payload):
        if topic == TOPIC_RULES:
            self.ruleset = data
        elif topic == TOPIC_RULE_CHECK:
            self._put(self.rulechecks, data['request_id'], data)
            self._emit('rule', data)
        elif topic == TOPIC_CONFIG:
            self.config.update({k: bool(v) for k, v in data.items() if k in CONFIG})
            if self.live:
                apply_config(payload)
            self._emit('config', self.config_snapshot())
        elif topic == TOPIC_NODE_FAILURE:
            node = data.get('node', '?')
            self._worker(node)['monitor'] = 'failed'
            failed = sorted(set(self.system.get('failed', [])) | {node})
            self.system = dict(self.system, failed=failed)
            self.system_event('suspended', f'node failure: {node} ({data.get("reason")}); '
                              f'restart signal sent, all components suspended until '
                              f'{node} is ready', ', '.join(failed))
        elif topic == TOPIC_SYSTEM_READY:
            node = data.get('node')
            failed = self.system.get('failed', [])
            if node not in failed:
                self.system_event(self.system['state'], f'{node} started: ready')
            else:
                failed = [f for f in failed if f != node]
                self.system = dict(self.system, failed=failed)
                if failed:
                    self.system_event('suspended', f'{node} ready; still waiting for '
                                      f'{", ".join(failed)}', ', '.join(failed))
                else:
                    self.system_event('ready', f'{node} ready after restart: all '
                                      f'components resume')
        elif topic == TOPIC_VOTER_ONLINE:
            self.voter_online = data
        elif topic == TOPIC_VOTER_EVENTS:
            self._put(self.votes, data['request_id'], data)
            self._emit('vote', data)
        elif topic == 'dispatcher/status':
            self.dispatcher = data
        elif topic == TOPIC_INPUT_TASK:
            self._put(self.requests, data['request_id'], data)
        elif topic == TOPIC_PLAN_RESULT:
            self.store_result(data)
        elif topic.startswith('sead/'):
            parts = topic.split('/')
            if parts[1] == 'monitor':          # sead/monitor/worker_recovered
                if not isinstance(data, dict):     # status / restart
                    return
                self._worker(data['worker_id'])['monitor'] = 'ok'
                if parts[2] == 'worker_recovered':
                    self.system_event(self.system['state'],
                                      f'{data["worker_id"]} recovered: heartbeat resumed')
                return
            _, _, wid, kind = parts
            if kind == 'execution':
                if wid in (TRACK_WORKER, 'local'):
                    self.store_exec(data)
                return
            w = self._worker(wid)
            if kind == 'status':
                w['status'] = data
            elif kind == 'heartbeat':
                w['last'] = data
                w['seen'] = self.now
                w['status'] = 'online'

    def _test_case(self, topic, data, payload):
        for case in TEST_CASES.values():
            active = self.test['case'] == case.key
            change = case.observe(topic, data, self.test if active else {'phase': 'idle'})
            if not change:
                continue
            phase, message, starts = change
            if starts:
                self.test = {'case': case.key, 'phase': phase, 'history': [],
                             'request_id': data.get('request_id')}
                self.system_event(self.system['state'],
                                  f'test case: {case.title} on {case.worker}')
            elif not active:
                continue
            elif phase:
                self.test['phase'] = phase
            self.test['history'] = self.test['history'] + [
                {'phase': self.test['phase'], 'message': message, 'ts': self.now}]

    def _diagram(self, topic, data, payload):
        """Derive the components' current activity from one MQTT message."""
        comp, flow = self.comp, self.flow
        parts = topic.split('/')
        if topic == TOPIC_INPUT_TASK:
            flow('input')
            if data.get('source') == 'dispatcher':
                comp('dispatcher', f'sent input task: {data.get("title")} (…{_short(data["request_id"])})')
            for w in DIAGRAM_WORKERS:
                if self.comps[w]['level'] not in ('fail', 'warn'):
                    comp(w, f'received input task {data.get("scenario")}: planning')
        elif topic == TOPIC_PLAN_RESULT:
            flow('plan')
            n = len(data.get('plan', []))
            comp(data['worker_id'], f'planned: {n} tasks, hash set sent to voter'
                 if data.get('success') else 'planned: no plan found, sent to voter')
        elif topic == 'worker_plan':
            flow('plan')
        elif topic == 'dispatcher/confirmed':
            flow('actor')
        elif parts[-1] == 'execution':
            w, ev = parts[2], data.get('event')
            if ev == 'awaiting_vote':
                comp(w, 'waiting for voter confirmation')
            elif ev == 'awaiting_dispatcher':
                comp(w, 'voter confirmed: plan sent to dispatcher')
            elif ev == 'start':
                comp(w, 'dispatcher confirmed: plan handed to actor nodes', 'ok')
            elif ev == 'end':
                st = data.get('status')
                if st == 'aborted':
                    comp(w, f'execution aborted: {data.get("reason")}', 'warn')
                elif st == 'success':
                    comp(w, 'plan executed: success, waiting for next input task', 'ok')
                elif st == 'failed':
                    comp(w, f'execution failed at T{data.get("step", 0):02d}', 'fail')
            if w in (TRACK_WORKER, 'local'):   # the actor nodes are simulated by the tracked worker
                if ev == 'running':
                    a = data['action']
                    comp('actor', f'executing T{data["step"]:02d} {a[0]}({", ".join(map(str, a[1:]))})')
                elif ev == 'failed':
                    comp('actor', f'step T{data["step"]:02d} failed: preconditions do not hold', 'fail')
                elif ev == 'world':
                    c = data['change']
                    comp('actor', f'world changed: {c[0]}[{c[1]}] = {c[2]}', 'warn')
                elif ev == 'end':
                    st = data.get('status')
                    comp('actor', {'success': 'plan executed: success',
                                   'aborted': f'aborted: {data.get("reason")}',
                                   'no_plan': 'nothing to execute'}.get(st, f'execution {st}'),
                         'ok' if st == 'success' else 'warn' if st == 'aborted' else 'fail')
        elif topic == TOPIC_VOTER_EVENTS:
            ev, rid = data.get('event'), _short(data.get('request_id'))
            n = len(data.get('expected', []))
            msg, level = {
                'waiting': (f'…{rid}: waiting for hash sets', 'info'),
                'received': (f'…{rid}: received hash set {len(data.get("received", []))}/{n}', 'info'),
                'checking': (f'…{rid}: matching {data["history"][-1]["message"]}', 'info'),
                'confirmed': (f'…{rid}: plan confirmed, workers notified', 'ok'),
                'rejected': (f'…{rid}: rejected ({data.get("reason")})', 'fail'),
                'incomplete': (f'…{rid}: incomplete ({data.get("reason")})', 'fail'),
                'no_plan': (f'…{rid}: agreed, no plan exists', 'ok'),
                'discarded': (f'…{rid}: hash sets discarded (node failure)', 'warn'),
            }.get(ev, (ev, 'info'))
            comp('voter', msg, level)
        elif topic == TOPIC_VOTER_ONLINE and data == 'offline':
            comp('voter', 'offline', 'fail')
        elif topic == TOPIC_RULE_CHECK:
            ev, last = data.get('event'), data['history'][-1]['message']
            if ev == 'passed':
                flow('actor')
                comp('dispatcher', 'rule check passed: plan confirmed to actor nodes', 'ok')
            elif ev == 'failed':
                comp('dispatcher', f'rule violated, plan discarded: {last}', 'fail')
            elif ev == 'checking':
                comp('dispatcher', f'rule check: {last}')
            elif ev == 'received':
                comp('dispatcher', 'rule check: confirmed plan received from workers')
            elif ev == 'discarded':
                comp('dispatcher', 'rule check aborted (node failure)', 'warn')
        elif topic == 'dispatcher/status':
            st = data.get('state')
            if st in ('idle', 'finished', 'stopped', 'waiting', 'suspended', 'offline'):
                m = data.get('message') or ''
                comp('dispatcher', m if m.startswith(st) else f'{st}: {m}'.rstrip(': '),
                     {'finished': 'ok', 'stopped': 'idle', 'idle': 'idle', 'suspended': 'warn',
                      'offline': 'fail'}.get(st, 'info'))
        elif topic == TOPIC_NODE_FAILURE:
            node = data.get('node', '?')
            flow('monitor', 'failure')
            comp('monitor', f'{node}: no heartbeat for {data.get("timeout_s", "?")} s: '
                 f'restart signal sent, node failure broadcast', 'fail')
            comp('voter', f'suspended: hash sets discarded, state cleared; waiting for {node}', 'warn')
            comp('dispatcher', f'suspended: sends nothing until {node} is ready', 'warn')
            for w in DIAGRAM_WORKERS:
                if w == node:
                    comp(w, 'failed: restart signal received', 'fail')
                else:
                    comp(w, 'suspended: reset, execution cancelled', 'warn')
        elif topic == TOPIC_SYSTEM_READY:
            node = data.get('node')
            if node in DIAGRAM_WORKERS:
                comp(node, 'start-up completed: ready sent', 'ok')
            if node in self.system.get('failed', []) and len(self.system['failed']) == 1:
                comp('voter', f'{node} ready: resumed', 'info')
                if self.comps['dispatcher']['level'] == 'warn':
                    comp('dispatcher', f'{node} ready: resumed', 'info')
                for w in DIAGRAM_WORKERS:
                    if w != node and self.comps[w]['level'] == 'warn':
                        comp(w, f'{node} ready: resumed', 'info')
        elif topic == 'sead/monitor/worker_recovered':
            comp('monitor', f'{data["worker_id"]} recovered: heartbeat resumed', 'ok')
            comp(data['worker_id'], 'restarted: back online', 'ok')
        elif len(parts) == 4 and parts[3] == 'heartbeat':
            flow('monitor', 'heartbeat')
        elif len(parts) == 4 and parts[3] == 'status' and data == 'offline':
            comp(parts[2], 'offline: process exited, container restarting', 'fail')
        elif len(parts) == 4 and parts[3] == 'fault' and data in TEST_CASES:
            text, level = TEST_CASES[data].node_status
            comp(parts[2], text or f'test case {data}', level)
        elif len(parts) == 4 and parts[3] == 'test' and isinstance(data, dict):
            comp(parts[2], f'test case: {data.get("message")}',
                 'ok' if data.get('event') == 'startup_completed' else 'fail'
                 if data.get('event') != 'corrupted' else 'warn')
        elif topic == TOPIC_MONITOR_STATUS:
            comp('monitor', 'restarted: no timers until the first heartbeats' if data == 'online'
                 else 'offline: restarting', 'info' if data == 'online' else 'fail')

    # --- snapshots for the UI ------------------------------------------------------

    def connected(self):
        return MQTT_STATE['connected'] if self.live else True

    def mqtt_snapshot(self):
        return MQTT_STATE if self.live else {'enabled': True, 'connected': True, 'replay': True}

    def config_snapshot(self):
        return dict(self.config, demo_delays=DEMO)

    def view(self, request_id):
        """Everything the UI shows for one request: the input (scenario, initial
        state) and the tracked worker's answer (plan, hashes, tree)."""
        result = self.tracked.get(request_id)
        if result is None:
            return None
        task = self.requests.get(request_id)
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
            'execution': list(self.execs.get(request_id, [])),
            'vote': self.votes.get(request_id),
            'rule_check': self.rulechecks.get(request_id),
        }

    def workers_list(self, now):
        return [{'id': wid, 'status': w['status'], 'monitor': w['monitor'],
                 'seq': (w['last'] or {}).get('seq') if isinstance(w['last'], dict) else None,
                 'uptime_s': (w['last'] or {}).get('uptime_s') if isinstance(w['last'], dict) else None,
                 'age_s': round(now - w['seen'], 1) if w['seen'] else None}
                for wid, w in sorted(self.workers.items())]

    def tests_snapshot(self, workers):
        run = self.test
        case = TEST_CASES.get(run['case'])
        out = {'cases': [c.info() for c in TEST_CASES.values()], 'run': None,
               'busy': False, 'monitor_timeout': MONITOR_TIMEOUT}
        if case:
            label, level = case.phases.get(run['phase'], (run['phase'], 'info'))
            target = next((w for w in workers if w['id'] == case.worker), None)
            out['busy'] = run['phase'] in case.busy_phases
            out['run'] = dict(run, title=case.title, worker=case.worker, label=label,
                              level=level, busy=out['busy'],
                              progress=case.progress(run['phase'], target))
        return out

    def workers_snapshot(self, now=None):
        now = now if now is not None else (time.time() if self.live else self.now)
        workers = self.workers_list(now)
        return {'mqtt': self.mqtt_snapshot(),
                'workers': workers,
                'dispatcher': self.dispatcher_snapshot(),
                'voter': self.voter_online,
                'system': self.system,
                'config': self.config_snapshot(),
                'rule_set': self.ruleset,
                'tests': self.tests_snapshot(workers),
                'tracked': {'worker_id': TRACK_WORKER if MQTT_STATE['enabled'] or not self.live
                            else 'local', 'latest': self.latest}}

    def dispatcher_snapshot(self):
        st = self.dispatcher
        if not isinstance(st, dict):
            return None
        st = dict(st)
        sent = [d['request_id'] for d in st.get('dispatched', [])]
        st['responses'] = {r: self.results.get(r, {}) for r in sent}
        st['votes'] = {r: (self.votes.get(r) or {}).get('state') for r in sent}
        st['rules'] = {r: (self.rulechecks.get(r) or {}).get('state') for r in sent}
        return st

    def diagram_snapshot(self, now=None):
        now = now if now is not None else (time.time() if self.live else self.now)
        comps = {k: dict(v) for k, v in self.comps.items()}
        # the monitor only publishes on failure/recovery: in between, show what it watches
        m = comps['monitor']
        if now - m['ts'] > 6 and self.connected():
            ages = {w: (now - self.workers[w]['seen'])
                    if w in self.workers and self.workers[w]['seen'] else None
                    for w in DIAGRAM_WORKERS}
            late = {w: a for w, a in ages.items() if a is None or a > 2}
            if late:
                w, a = next(iter(late.items()))
                m.update(msg=f'{w}: no heartbeat for {a:.1f} s (timer {MONITOR_TIMEOUT:g} s)'
                         if a is not None else f'{w}: no heartbeat seen yet', level='warn')
            else:
                m.update(msg=f'watching {len(ages)} workers: heartbeats OK, timers reset', level='ok')
        return {'components': comps,
                'flows': {k: {'age': round(now - v['ts'], 2), 'kind': v['kind']}
                          for k, v in self.flows.items()},
                'system': {'state': self.system['state'], 'failed_node': self.system['failed_node']},
                'mqtt': self.mqtt_snapshot(), 'demo': self.config.get('demo'),
                'track_worker': TRACK_WORKER, 'workers': DIAGRAM_WORKERS,
                'system_port': SYSTEM_PUBLIC_PORT, 'main_port': MAIN_PUBLIC_PORT,
                'now': now}


LIVE = UIState(live=True)


###############################################################################
# Message journal and markers (start points for the replay)

JOURNAL = {'offset': 0, 'items': []}    # items: (ts, topic, payload); index = offset + i
MARKERS = []                             # {'id', 'kind', 'title', 'ts', 'index', 'base'}
MAX_JOURNAL = int(os.environ.get('REPLAY_JOURNAL', '50000'))
MAX_MARKERS = 30
_marker_ids = iter(range(1, 10 ** 9))


def _marker_for(topic, data):
    """(kind, title) if this message starts something worth replaying."""
    if topic == TOPIC_INPUT_TASK and isinstance(data, dict) and data.get('source') in ('web', 'local'):
        return 'scenario', f'Scenario run: {data.get("title", data.get("scenario"))}'
    if topic == 'dispatcher/status' and isinstance(data, dict) \
            and data.get('state') in ('waiting', 'running') and data.get('run_id'):
        prev = LIVE.dispatcher if isinstance(LIVE.dispatcher, dict) else {}
        if prev.get('run_id') != data['run_id']:
            return 'dispatcher', f'Dispatcher run {data["run_id"]}'
    if topic == TOPIC_TEST and isinstance(data, dict) and data.get('case') in TEST_CASES \
            and data.get('action') == 'start':
        return 'test', f'Test case: {TEST_CASES[data["case"]].title} ({data.get("worker")})'
    return None


def ingest(topic, payload, ts=None):
    """Every message: journal it (with a marker if it starts a run), then
    update the live UI state."""
    ts = ts or time.time()
    if isinstance(payload, str):
        payload = payload.encode()
    with LOCK:
        mark = _marker_for(topic, _parse(payload))
        index = JOURNAL['offset'] + len(JOURNAL['items'])
        if mark:
            MARKERS.append({'id': next(_marker_ids), 'kind': mark[0], 'title': mark[1],
                            'ts': ts, 'index': index, 'base': LIVE.clone()})
            del MARKERS[:-MAX_MARKERS]
        JOURNAL['items'].append((ts, topic, payload))
        drop = len(JOURNAL['items']) - MAX_JOURNAL
        if drop > 0:
            del JOURNAL['items'][:drop]
            JOURNAL['offset'] += drop
            MARKERS[:] = [m for m in MARKERS if m['index'] >= JOURNAL['offset']]
        LIVE.apply(topic, payload, ts)


def describe(topic, payload):
    """One line for the replay bar: what this message is."""
    d = _parse(payload)
    parts = topic.split('/')
    try:
        if topic == TOPIC_INPUT_TASK:
            who = 'dispatcher' if d.get('source') == 'dispatcher' else 'web UI'
            return f'{who} → workers: input task {d["scenario"]} ({d["request_id"]})'
        if topic == TOPIC_PLAN_RESULT:
            return (f'{d["worker_id"]} → voter: hash set, {len(d["plan"])} tasks'
                    if d['success'] else f'{d["worker_id"]} → voter: no plan found')
        if topic == TOPIC_VOTER_EVENTS:
            return f'voter: {d["event"]}: {d["history"][-1]["message"]}'
        if topic == TOPIC_VOTER_CONFIRMED:
            return f'voter → workers: plan confirmed ({d["request_id"]})'
        if topic == 'worker_plan':
            return f'{d["worker_id"]} → dispatcher: voter-confirmed plan for the rule check'
        if topic == TOPIC_RULE_CHECK:
            return f'dispatcher rule check: {d["event"]}: {d["history"][-1]["message"]}'
        if topic == 'dispatcher/confirmed':
            return f'dispatcher → workers: rules passed, execute ({d["request_id"]})'
        if topic == 'dispatcher/status':
            return f'dispatcher: {d.get("state")}: {d.get("message", "")}'
        if topic == TOPIC_NODE_FAILURE:
            return f'monitor → all: node failure {d["node"]} ({d.get("reason")})'
        if topic == TOPIC_SYSTEM_READY:
            return f'{d.get("node")} → all: ready ({d.get("reason")})'
        if topic == TOPIC_CONFIG:
            return f'config: demo mode {"on" if d.get("demo") else "off"}'
        if topic == TOPIC_VOTER_ONLINE:
            return f'voter {d}'
        if topic == TOPIC_RULES:
            return 'dispatcher: rule set published'
        if topic == TOPIC_TEST:
            title = TEST_CASES[d['case']].title if d.get('case') in TEST_CASES else d.get('case')
            return f'web UI: test case {title} {"ended" if d.get("action") == "end" else "started"}'
        if topic == TOPIC_MONITOR_STATUS:
            return f'monitor {d}'
        if topic == 'sead/monitor/restart':
            return 'web UI → monitor: restart'
        if topic == 'dispatcher/control':
            return f'web UI → dispatcher: {d}'
        if len(parts) == 4 and parts[3] == 'test':
            return f'{parts[2]} (test case): {d["message"]}'
        if parts[:2] == ['sead', 'monitor']:
            return f'monitor: {d["worker_id"]} {parts[2].replace("worker_", "")}'
        if len(parts) == 4 and parts[3] == 'execution':
            ev = d['event']
            extra = (f' T{d["step"]:02d} {d["action"][0]}' if 'action' in d else
                     f' {d["status"]}' if ev == 'end' else '')
            return f'{parts[2]} execution: {ev}{extra}'
        if len(parts) == 4 and parts[3] == 'status':
            return f'{parts[2]}: {d}'
        if len(parts) == 4 and parts[3] == 'fault':
            if not d:
                return f'web UI → {parts[2]}: test-case fault cleared'
            title = TEST_CASES[d].title if d in TEST_CASES else d
            return f'web UI → {parts[2]}: test case {title}'
    except (KeyError, TypeError, IndexError, AttributeError):
        pass
    return topic


###############################################################################
# Replay: one shared cursor (both replay pages show the same step)

FINAL_VOTES = ('confirmed', 'rejected', 'incomplete', 'no_plan', 'discarded')
FINAL_RULES = ('passed', 'failed', 'discarded')
STAGE_TOPICS = (TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT, TOPIC_VOTER_EVENTS, 'worker_plan',
                TOPIC_RULE_CHECK, TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY)


class Stager:
    """Finds the replay stops of a recording: the end of each stage of a
    cycle, plus node failure and system ready in between.
        1/5  dispatcher (or web UI) has sent the input task to the workers
        2/5  all workers have finished planning (hash sets published)
        3/5  voter has finished the comparison (final verdict)
        4/5  all workers have sent the confirmed plan to the dispatcher
        5/5  dispatcher has finished the rule check (before the next cycle)
    Scans the journal incrementally; stops: [(journal index, label)]."""

    def __init__(self, start):
        self.pos = start                 # next absolute journal index to scan
        self.stops = []
        self.plans, self.handed, self.done = {}, {}, set()

    def scan(self):
        n = len(DIAGRAM_WORKERS)
        off, items = JOURNAL['offset'], JOURNAL['items']
        for i in range(max(self.pos, off), off + len(items)):
            ts, topic, payload = items[i - off]
            notice = topic.startswith('sead/workers/') and topic.endswith('/test')
            if topic not in STAGE_TOPICS and not notice:
                continue
            d = _parse(payload)
            if not isinstance(d, dict):
                continue
            rid = d.get('request_id')
            label = None
            if notice:
                label = f'test case: {d.get("worker_id")}: {d.get("message")}'
            elif topic == TOPIC_INPUT_TASK:
                who = 'dispatcher' if d.get('source') == 'dispatcher' else 'web UI'
                label = f'1/5 {who} sent the input task to the workers: {d.get("title")} ({rid})'
            elif topic == TOPIC_PLAN_RESULT:
                self.plans[rid] = self.plans.get(rid, 0) + 1
                if self.plans[rid] == n:
                    label = f'2/5 plan calculation finished: all {n} workers sent their hash sets ({rid})'
            elif topic == TOPIC_VOTER_EVENTS:
                if d.get('state') in FINAL_VOTES and (rid, 'vote') not in self.done:
                    self.done.add((rid, 'vote'))
                    label = (f'3/5 voter finished the comparison: {d["state"]}'
                             + (f' ({d["reason"]})' if d.get('reason') else ''))
            elif topic == 'worker_plan':
                self.handed[rid] = self.handed.get(rid, 0) + 1
                if self.handed[rid] == n:
                    label = f'4/5 all {n} workers sent the confirmed plan to the dispatcher ({rid})'
            elif topic == TOPIC_RULE_CHECK:
                if d.get('state') in FINAL_RULES and (rid, 'rules') not in self.done:
                    self.done.add((rid, 'rules'))
                    label = (f'5/5 rule check finished: {d["state"]}: '
                             f'{d["history"][-1]["message"]} (end of the cycle)')
            elif topic == TOPIC_NODE_FAILURE:
                label = f'node failure: {d.get("node")} ({d.get("reason")}): system suspended'
            elif topic == TOPIC_SYSTEM_READY:
                label = f'{d.get("node")} ready: {d.get("reason")}'
            if label:
                self.stops.append((i, label))
        self.pos = off + len(items)
        return self.stops


class TestStager:
    """Stops of a test case recording: every step of the test case (each
    entry of its log in the Test cases panel: the start, every phase change
    and every observation), from its start until it has finished, i.e. the
    first phase outside its busy phases (recovered, completed, ended, ...:
    the system is back to normal). The recording ends there.
    Same interface as Stager."""

    def __init__(self, start, case_key):
        self.start = start
        self.pos = start                 # next absolute journal index to scan
        self.stops = []
        self.case = TEST_CASES.get(case_key)
        self.run = {'phase': 'idle'}
        self.done = self.case is None

    def scan(self):
        if self.done:
            return self.stops
        case = self.case
        off, items = JOURNAL['offset'], JOURNAL['items']
        for i in range(max(self.pos, off), off + len(items)):
            self.pos = i + 1
            ts, topic, payload = items[i - off]
            data = _parse(payload)
            try:
                change = case.observe(topic, data, self.run)
            except (KeyError, TypeError, IndexError, AttributeError, ValueError):
                continue
            if not change:
                continue
            phase, message, starts = change
            if starts:
                if i != self.start:      # the next run of this test case: a new recording
                    self.done = True
                    break
                self.run = {'phase': phase, 'request_id': data.get('request_id')}
            elif phase:
                self.run = dict(self.run, phase=phase)
            label = case.phases.get(self.run['phase'], (self.run['phase'],))[0]
            self.stops.append((i, f'{len(self.stops) + 1}. {label}: {message}'))
            if self.run['phase'] not in case.busy_phases:
                self.done = True         # finished: the system is back to normal
                break
        return self.stops


class Replay:
    def __init__(self):
        self.lock = threading.Lock()
        self.marker = None
        self.state = None
        self.step = 0
        self.applied = None        # absolute journal index applied up to (inclusive)
        self.version = 0

    def reset(self):
        """System reset: the recordings are gone."""
        with self.lock:
            self.marker, self.state, self.step, self.applied = None, None, 0, None
            self.version += 1

    def _steps(self):
        """Stops of the open recording, [(journal index, label)] (see Stager):
        from its marker to the next recording. A test case started during a
        scenario or dispatcher run belongs to that run and does not end it.
        A test case recording has the stops of its test case (see TestStager)
        and ends when the test case has finished."""
        with LOCK:
            off, items = JOURNAL['offset'], JOURNAL['items']
            m = self.marker
            start = m['index'] - off
            if start < 0:
                return None
            if m['kind'] == 'test':      # ends where its test case has finished (TestStager)
                end = off + len(items)
            else:
                end = next((n['index'] for n in MARKERS if n['index'] > m['index']
                            and n['kind'] != 'test'), off + len(items))
            if 'stager' not in m:
                if m['kind'] == 'test':
                    first = _parse(items[start][2]) if start < len(items) else {}
                    m['stager'] = TestStager(m['index'], first.get('case')
                                             if isinstance(first, dict) else None)
                else:
                    m['stager'] = Stager(m['index'])
            stager = m['stager']
            return [s for s in stager.scan() if s[0] < end]

    def open(self, marker_id):
        with LOCK:
            m = next((m for m in MARKERS if m['id'] == marker_id), None)
        if m is None:
            raise KeyError(f'no recording {marker_id}')
        with self.lock:
            self.marker = m
            self._goto(0)

    def _goto(self, step):
        steps = self._steps()
        if steps is None:
            self.marker, self.state = None, None
            raise KeyError('recording no longer in the journal')
        step = max(0, min(step, len(steps)))
        target = steps[step - 1][0] if step else self.marker['index'] - 1
        if self.state is None or self.applied is None or target < self.applied:
            self.state = self.marker['base'].clone(keep=MAX_ENTRIES)
            self.state.now = self.marker['ts']
            self.applied = self.marker['index'] - 1
        with LOCK:
            off = JOURNAL['offset']
            items = JOURNAL['items'][self.applied + 1 - off:target + 1 - off]
        for ts, topic, payload in items:
            self.state.apply(topic, payload, ts)
        self.applied, self.step = target, step
        self.version += 1

    def move(self, delta=None, step=None):
        with self.lock:
            if self.marker is None:
                raise KeyError('no recording open')
            self._goto(step if step is not None else self.step + delta)

    def cursor(self):
        if self.marker is None:
            return None
        steps = self._steps() or []
        with LOCK:
            item = (JOURNAL['items'][self.applied - JOURNAL['offset']]
                    if self.step and self.applied >= JOURNAL['offset'] else None)
        label = steps[self.step - 1][1] if 0 < self.step <= len(steps) else None
        m = self.marker
        return {'marker': {k: m[k] for k in ('id', 'kind', 'title', 'ts')},
                'step': self.step, 'steps': len(steps), 'version': self.version,
                'ts': self.state.now, 't_rel': round(self.state.now - m['ts'], 2),
                'topic': item[1] if item else None,
                'desc': label or ('start of the recording (state just before its first message)'
                                  if not item else describe(item[1], item[2]))}

    def snapshot(self, since=None):
        with LOCK:
            markers = [{k: m[k] for k in ('id', 'kind', 'title', 'ts')} for m in reversed(MARKERS)]
        with self.lock:
            cur = self.cursor()
            out = {'cursor': cur, 'markers': markers}
            if cur is None or (since is not None and since == self.version):
                return dict(out, unchanged=cur is not None)
            st = self.state
            return dict(out, workers=st.workers_snapshot(), view=st.view(st.latest) if st.latest else None,
                        system=st.diagram_snapshot())


REPLAY = Replay()


###############################################################################
# MQTT

def run_locally(task):
    """Offline mode (no MQTT): plan and execute in this process; the results
    go through ingest() like MQTT messages, so they can be replayed too."""
    ingest(TOPIC_INPUT_TASK, json.dumps(task))
    ingest(TOPIC_PLAN_RESULT, json.dumps(plan_request(task, 'local')))
    result = LIVE.tracked[task['request_id']]

    def emit(event, **fields):
        ingest('sead/workers/local/execution',
               json.dumps(dict(request_id=task['request_id'], worker_id='local',
                               event=event, ts=time.time(), **fields)))
    LOCAL_EXEC['cancel'].set()
    cancel = LOCAL_EXEC['cancel'] = threading.Event()
    threading.Thread(target=execute_plan, daemon=True,
                     args=(task, [tuple(a) for a in result['plan']],
                           LOCAL_STEP_DELAY, emit, cancel)).start()


LOCAL_EXEC = {'cancel': threading.Event()}


SUBSCRIPTIONS = [('sead/workers/+/heartbeat', 0), ('sead/workers/+/status', 1),
                 ('sead/workers/+/fault', 1), ('sead/workers/+/test', 1),
                 (TOPIC_TEST, 1), ('dispatcher/control', 1),
                 ('sead/monitor/+', 1), ('dispatcher/status', 1),
                 (TOPIC_PLAN_RESULT, 1), (TOPIC_INPUT_TASK, 1),
                 (TOPIC_EXECUTION, 1), (TOPIC_VOTER_EVENTS, 1),
                 (TOPIC_VOTER_ONLINE, 1), (TOPIC_VOTER_CONFIRMED, 1),
                 (TOPIC_NODE_FAILURE, 1),
                 (TOPIC_SYSTEM_READY, 1), (TOPIC_CONFIG, 1), (TOPIC_RULE_CHECK, 1),
                 ('worker_plan', 1), ('dispatcher/confirmed', 1),
                 (TOPIC_RULES, 1)]


def reset_system():
    """Reset button: clear every test-case fault (retained), restart every
    component (system/reset: each exits, Docker restarts it with empty
    state), clear the UI state and the replay recordings, and re-read the
    retained messages (demo mode setting, rule set, statuses)."""
    global LIVE
    with LOCK:
        workers = sorted(set(DIAGRAM_WORKERS) | set(LIVE.workers))
    for w in workers:
        MQTT_CLIENT.publish(topic_fault(w), '', qos=1, retain=True)
    MQTT_CLIENT.publish(TOPIC_RESET, json.dumps({'by': 'web', 'ts': time.time()}), qos=1)
    with LOCK:
        LIVE = UIState(live=True)
        JOURNAL['offset'] += len(JOURNAL['items'])
        JOURNAL['items'].clear()
        MARKERS.clear()
        LIVE.system_event('ready', 'system reset: all components restarted, state cleared')
    REPLAY.reset()
    broadcast('reset', {})
    MQTT_CLIENT.subscribe(SUBSCRIPTIONS)        # retained messages are sent again
    return workers


def start_mqtt():
    host = os.environ.get('MQTT_HOST')
    if not host or mqtt is None:
        return
    port = int(os.environ.get('MQTT_PORT', '1883'))
    MQTT_STATE['enabled'] = True
    global MQTT_CLIENT
    client = MQTT_CLIENT = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='sead-web')

    def on_connect(c, userdata, flags, reason_code, properties):
        MQTT_STATE['connected'] = not reason_code.is_failure
        c.subscribe(SUBSCRIPTIONS)

    def on_disconnect(c, userdata, flags, reason_code, properties):
        MQTT_STATE['connected'] = False

    def on_message(c, userdata, msg):
        ingest(msg.topic, msg.payload)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect_async(host, port, keepalive=10)
    client.loop_start()


###############################################################################
# HTTP

class Handler(BaseHTTPRequestHandler):
    root_page = 'index.html'          # what '/' serves on this port
    replay_page = 'index.html'        # what '/replay' serves on this port

    def log_message(self, fmt, *args):
        pass

    def _send(self, body, ctype, code=200):
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-cache')
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, code=200):
        self._send(json.dumps(obj).encode(), 'application/json', code)

    def _page(self, name, replay=False):
        with open(os.path.join(HERE, name), 'rb') as f:
            body = f.read()
        if replay:   # same page, switched to replay mode before its own script runs
            body = body.replace(b'<script>', b'<script>window.REPLAY = true;</script>\n'
                                b'<script src="/replay.js" defer></script>\n<script>', 1)
        self._send(body, 'text/html; charset=utf-8')

    def _state(self, q):
        """The UI state to answer from: live, or the replay cursor (?replay=1)."""
        if q.get('replay'):
            if REPLAY.state is None:
                raise KeyError('no recording open')
            return REPLAY.state
        return LIVE

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        try:
            if url.path == '/':
                self._page(self.root_page)
            elif url.path in ('/system', '/system.html'):
                self._page('system.html')
            elif url.path == '/replay':
                self._page(self.replay_page, replay=True)
            elif url.path == '/replay/system':
                self._page('system.html', replay=True)
            elif url.path == '/replay.js':
                with open(os.path.join(HERE, 'replay.js'), 'rb') as f:
                    self._send(f.read(), 'text/javascript; charset=utf-8')
            elif url.path == '/api/scenarios':
                self._json({
                    'scenarios': [{'key': k, 'title': s['title'],
                                   'description': s['description'],
                                   'mission': [list(t) for t in sead_htn.mission_of(s)],
                                   'state': state_to_dict(s['state']()),
                                   'events': s['events']}
                                  for k, s in sead_htn.SCENARIOS.items()]})
            elif url.path == '/api/view':
                with LOCK:
                    st = self._state(q)
                    rid = q.get('request_id') or st.latest
                    v = st.view(rid) if rid else None
                    body = json.dumps(v if v else {'pending': True, 'request_id': rid})
                self._send(body.encode(), 'application/json')
            elif url.path == '/api/system':
                with LOCK:
                    body = json.dumps(self._state(q).diagram_snapshot())
                self._send(body.encode(), 'application/json')
            elif url.path == '/api/workers':
                with LOCK:
                    body = json.dumps(self._state(q).workers_snapshot())
                self._send(body.encode(), 'application/json')
            elif url.path == '/api/replay/state':
                since = int(q['since']) if q.get('since') not in (None, '', '-1') else None
                self._json(REPLAY.snapshot(since))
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
        if url.path == '/api/replay':
            return self._replay(body)
        if MQTT_CLIENT is None or not MQTT_STATE['connected']:
            return self._json({'error': 'MQTT broker not connected'}, 503)
        if url.path == '/api/config':
            changes = {k: bool(body[k]) for k in CONFIG if k in body}
            if not changes:
                return self._json({'error': f'expected one of {list(CONFIG)}'}, 400)
            new = dict(CONFIG, **changes)
            MQTT_CLIENT.publish(TOPIC_CONFIG, json.dumps(new), qos=1, retain=True)
            return self._json({'ok': True, 'config': new})
        if url.path == '/api/test_case':
            return self._test_case(body.get('case'), body.get('action', 'start'))
        if url.path == '/api/reset':
            return self._json({'ok': True, 'restarted': reset_system()})
        if url.path != '/api/dispatcher':
            return self._json({'error': 'not found'}, 404)
        action = body.get('action')
        if action not in ('start', 'stop', 'loop'):
            return self._json({'error': 'action must be "start", "stop" or "loop"'}, 400)
        command = action if action != 'loop' else ('loop on' if body.get('enabled') else 'loop off')
        MQTT_CLIENT.publish('dispatcher/control', command, qos=1)
        self._json({'ok': True, 'command': command})

    def _test_case(self, key, action):
        case = TEST_CASES.get(key)
        if case is None:
            return self._json({'error': f'unknown test case {key!r}'}, 400)
        request_id = None
        with LOCK:
            run = LIVE.test
            if action == 'end':
                if run['case'] != key or run['phase'] not in case.end_phases:
                    return self._json({'error': f'{case.title} is not running'}, 409)
                commands = case.end_commands()
            elif action == 'start':
                if case.worker not in LIVE.workers:
                    return self._json({'error': f'target {case.worker} not seen yet'}, 409)
                if LIVE.tests_snapshot([])['busy']:
                    return self._json({'error': 'a test case is still running'}, 409)
                disp = LIVE.dispatcher if isinstance(LIVE.dispatcher, dict) else {}
                if case.needs_idle_dispatcher and disp.get('state') in ('waiting', 'running',
                                                                         'suspended'):
                    return self._json({'error': 'stop the dispatcher run first: this test '
                                                'case has the dispatcher send its own input'}, 409)
                if case.needs_idle_dispatcher and disp.get('state') in (None, 'offline'):
                    return self._json({'error': 'the dispatcher is not running'}, 409)
                request_id = f'{int(time.time())}-{key[:4]}'
                commands = case.commands(request_id)
            else:
                return self._json({'error': 'action must be "start" or "end"'}, 400)
        MQTT_CLIENT.publish(TOPIC_TEST, json.dumps({
            'case': key, 'action': action, 'worker': case.worker, 'request_id': request_id,
            'ts': time.time()}), qos=1)

        def publish_all():
            t0 = time.monotonic()
            for c in sorted(commands, key=lambda c: c['after']):
                time.sleep(max(0.0, t0 + c['after'] - time.monotonic()))
                MQTT_CLIENT.publish(c['topic'], c['payload'], qos=1, retain=c['retain'])
        threading.Thread(target=publish_all, daemon=True).start()
        self._json({'ok': True, 'case': key, 'action': action, 'worker': case.worker,
                    'request_id': request_id})

    def _replay(self, body):
        action = body.get('action')
        try:
            if action == 'open':
                REPLAY.open(int(body['marker']))
            elif action == 'step':
                REPLAY.move(delta=int(body.get('delta', 1)))
            elif action == 'seek':
                REPLAY.move(step=int(body['step']))
            else:
                return self._json({'error': 'action must be "open", "step" or "seek"'}, 400)
        except (KeyError, ValueError) as e:
            return self._json({'error': str(e).strip("'")}, 400)
        self._json({'ok': True, 'cursor': REPLAY.cursor()})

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
            with LOCK:
                hello = json.dumps({
                    'worker_id': TRACK_WORKER if MQTT_STATE['enabled'] else 'local',
                    'view': LIVE.view(LIVE.latest) if LIVE.latest else None,
                    'system': LIVE.system, 'config': LIVE.config_snapshot()})
            self.wfile.write(f'event: hello\ndata: {hello}\n\n'.encode())
            self.wfile.flush()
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
        if not MQTT_STATE['enabled']:
            task = make_input_task(request_id, key, 'local')
            self._json({'request_id': request_id, 'worker_id': 'local'})
            return run_locally(task)
        if MQTT_CLIENT is None or not MQTT_STATE['connected']:
            return self._json({'error': 'MQTT broker not connected'}, 503)
        task = make_input_task(request_id, key, 'web')
        MQTT_CLIENT.publish(TOPIC_INPUT_TASK, json.dumps(task), qos=1)
        self._json({'request_id': request_id, 'worker_id': TRACK_WORKER})


class SystemHandler(Handler):
    """Second port: '/' is the live architecture diagram (same API)."""
    root_page = 'system.html'
    replay_page = 'system.html'


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    host = os.environ.get('HOST', '127.0.0.1')
    start_mqtt()
    sys_server = ThreadingHTTPServer((host, SYSTEM_PORT), SystemHandler)
    threading.Thread(target=sys_server.serve_forever, daemon=True).start()
    print(f'system diagram on http://{host}:{SYSTEM_PORT}', flush=True)
    server = ThreadingHTTPServer((host, port), Handler)
    print(f'SEAD HTN UI on http://{host}:{port}  (Ctrl+C to stop)', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
