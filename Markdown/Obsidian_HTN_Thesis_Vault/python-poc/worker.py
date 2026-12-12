"""
SEAD HTN worker node.

Loads the SEAD HTN domain (sead_htn.py), publishes a periodic heartbeat
over MQTT so that other components (voter, monitor, web UI) can tell which
workers are alive, and plans for every input task from the dispatcher.

Topics (WORKER_ID defaults to the container hostname):
    input_task                    subscribed: input tasks from the dispatcher
    plan_result                   JSON, QoS 1: plan, per-task hashes and
                                  decomposition tree for each input task
                                  (see protocol.py)
    sead/workers/<id>/execution   JSON, QoS 1: simulated execution of the
                                  plan, one message per step. A new input
                                  task aborts a running execution.
    system/node_failure           subscribed: suspend -- reset, cancel the
                                  current plan execution, ignore input tasks
    system/ready                  published at the end of every start-up (JSON {node}):
                                  this worker is ready. Subscribed: resume once every
                                  failed node has sent it
    system/reset                  subscribed: full reset -> exit (Docker restarts it)
    sead/workers/<id>/restart     subscribed: restart this worker (the
                                  process exits; Docker restarts the container)
    sead/workers/<id>/fault       subscribed: test cases (test_cases.py):
                                  "heartbeat_failure"       stop heartbeats and planning
                                  "corrupted_transmission"  alter one hash of the next
                                                            hash set on its way out
                                  "restart_failure"         (retained) as heartbeat_failure;
                                                            every later start-up aborts
                                  "init_failure"            (retained) restart; the
                                                            start-up never completes
                                  ""                        (retained) clear the fault
    sead/activity/<id>            JSON, retained: what this worker is doing (see
                                  protocol.Activity), published on every change; a
                                  report caused by a test-case fault names it
                                  ("test_fault" field)
    voter/confirmed               subscribed: the voter's confirmation of a
                                  plan -> send it to the dispatcher
    worker_plan                   JSON, QoS 1: the confirmed plan, to the
                                  dispatcher's rule check
    dispatcher/confirmed          subscribed: rule check passed -> execute
    system/config                 subscribed (retained): demo mode

Execution only after both confirmations: after planning the worker publishes
its hash set and waits ("awaiting_vote"). On voter/confirmed it sends the
confirmed (majority) plan to the dispatcher and waits again
("awaiting_dispatcher"). Only on dispatcher/confirmed -- every task pair
passed the rule set -- does it execute that plan. Without a confirmation
nothing is executed; the waiting plan is dropped by the next input task or
a node failure. Demo mode adds delays:
worker-N publishes its hash set after N * 3 s; execution runs at the normal speed.
    sead/workers/<id>/heartbeat   JSON, QoS 0, every HEARTBEAT_INTERVAL s
    sead/workers/<id>/status      "online" / "offline", retained, QoS 1.
                                  "offline" is also the MQTT last will, so the
                                  broker publishes it if the worker dies.

Start-up: connect, then wait STARTUP_WAIT s for a retained fault (test
cases) before going online (status "online", heartbeats, planning).

Environment:
    MQTT_HOST           broker host            (default: localhost)
    MQTT_PORT           broker port            (default: 1883)
    WORKER_ID           worker id              (default: hostname)
    HEARTBEAT_INTERVAL  seconds between beats  (default: 1.0)
    EXEC_STEP_DELAY     seconds per executed plan step (default: 1.0)
    STARTUP_WAIT        seconds the start-up waits for a retained fault (default: 1.0)
"""

import copy
import json
import os
import signal
import socket
import threading
import time

import paho.mqtt.client as mqtt

import sead_htn                      # loads and registers the HTN domain
from sead_htn import gtpyhop
from protocol import (TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT, TOPIC_NODE_FAILURE,
                      TOPIC_SYSTEM_READY, TOPIC_VOTER_CONFIRMED, TOPIC_WORKER_PLAN,
                      TOPIC_DISPATCHER_CONFIRMED, TOPIC_CONFIG, CONFIG, DEMO, PUBLISH_DELAY,
                      PLAN_STEP_DELAY,
                      apply_config, demo, topic_restart, topic_fault,
                      TOPIC_RESET, reset_exit, Activity)
from planner import plan_request, execute_plan

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
WORKER_ID = os.environ.get('WORKER_ID') or socket.gethostname()
INTERVAL = float(os.environ.get('HEARTBEAT_INTERVAL', '1.0'))
STEP_DELAY = float(os.environ.get('EXEC_STEP_DELAY', '1.0'))
STARTUP_WAIT = float(os.environ.get('STARTUP_WAIT', '1.0'))

TOPIC_HEARTBEAT = f'sead/workers/{WORKER_ID}/heartbeat'
TOPIC_STATUS = f'sead/workers/{WORKER_ID}/status'
TOPIC_EXEC = f'sead/workers/{WORKER_ID}/execution'


def worker_number():
    digits = ''.join(ch for ch in WORKER_ID if ch.isdigit())
    return int(digits) if digits else 1


def step_delay():
    return STEP_DELAY                  # execution is not slowed down in demo mode


def log(msg):
    print(f'[{WORKER_ID}] {msg}', flush=True)


class Executor:
    """Runs one simulated plan execution at a time in a background thread;
    starting a new one aborts the running one."""

    def __init__(self, client):
        self.client = client
        self.lock = threading.Lock()
        self.cancel = threading.Event()
        self.thread = None
        self.abort_reason = None
        self.on_event = None           # callback(event, fields): the worker's activity

    def abort(self, reason):
        """Cancel the running execution (if any) between two steps."""
        with self.lock:
            self._abort(reason)

    def _abort(self, reason):
        if self.thread and self.thread.is_alive():
            self.abort_reason = reason
            self.cancel.set()
            self.thread.join(timeout=2)

    def start(self, task, plan):
        with self.lock:
            self._abort('new input task')
            self.cancel = threading.Event()
            self.thread = threading.Thread(target=self._run, daemon=True,
                                           args=(task, plan, self.cancel))
            self.thread.start()

    def emit(self, rid, event, **fields):
        """Publish one execution event for request `rid`."""
        msg = dict(request_id=rid, worker_id=WORKER_ID, event=event,
                   ts=time.time(), **fields)
        self.client.publish(TOPIC_EXEC, json.dumps(msg), qos=1)
        if self.on_event:
            self.on_event(event, fields)
        if event in ('failed', 'end', 'awaiting_vote'):
            log(f'execution {rid}: {event} {fields.get("status", "")}'.rstrip())

    def _run(self, task, plan, cancel):
        rid = task['request_id']

        def emit(event, **fields):
            if event == 'end' and fields.get('status') == 'aborted':
                fields['reason'] = self.abort_reason
            if event == 'start':
                fields['confirmed'] = task.get('_confirmed', False)
            self.emit(rid, event, **fields)

        execute_plan(task, [tuple(a) for a in plan], step_delay(), emit, cancel)


def main():
    gtpyhop.verbose = 0
    domain = gtpyhop.current_domain.__name__

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'worker-{WORKER_ID}')
    client.will_set(TOPIC_STATUS, 'offline', qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    executor = Executor(client)
    activity = Activity(client, WORKER_ID)
    mode = {'suspended': False, 'hung': False,
            'failed': set(),           # nodes reported failed; suspended until each is ready
            'started': False,          # start-up completed (online, heartbeats, planning)
            'startup_fault': None,     # retained fault seen during start-up
            'corrupt_next': False}     # test case: corrupt the next hash set
    startup_changed = threading.Event()
    # the one request whose plan waits for the voter's confirmation
    gate = {'pending': None, 'gen': 0}     # gen: bumped by every new task / suspension
    gate_lock = threading.Lock()

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log(f'connect failed: {reason_code}')
            return
        log(f'connected to {MQTT_HOST}:{MQTT_PORT}')
        if mode['started']:                # reconnect; at start-up: after the fault check
            c.publish(TOPIC_STATUS, 'online', qos=1, retain=True)
        c.subscribe([(TOPIC_INPUT_TASK, 1), (TOPIC_NODE_FAILURE, 1), (TOPIC_SYSTEM_READY, 1),
                     (topic_restart(WORKER_ID), 1), (topic_fault(WORKER_ID), 1),
                     (TOPIC_VOTER_CONFIRMED, 1), (TOPIC_DISPATCHER_CONFIRMED, 1),
                     (TOPIC_CONFIG, 1), (TOPIC_RESET, 1)])

    def corrupt(result):
        """Test case "corrupted transmission": the plan is correct, but one
        hash of the hash set is altered on its way to the voter."""
        result = copy.deepcopy(result)
        h = result['hashes'][len(result['hashes']) // 2]
        original = h['hash']
        h['hash'] = ('0' if original[0] != '0' else '1') + original[1:]
        log(f'TEST CASE: hash of {h["task_id"]} {h["name"]} corrupted in transmission '
            f'({original[:8]}… → {h["hash"][:8]}…)')
        return result

    def publish_result(task, result, gen):
        """Simulate the plan calculation (PLAN_STEP_DELAY s per task), publish
        the hash set PUBLISH_DELAY s after it (plus the demo stagger, if on),
        then wait for the voter's confirmation before executing."""
        calc = PLAN_STEP_DELAY * len(result['plan'])
        if calc:
            activity('planning', f'{task["scenario"]}: calculating the plan '
                     f'({PLAN_STEP_DELAY:g} s per task)', request_id=task['request_id'])
            time.sleep(calc)
            with gate_lock:
                if gen != gate['gen'] or mode['suspended'] or mode['hung']:
                    return                 # superseded or suspended meanwhile
        delay = PUBLISH_DELAY
        if demo():
            delay += DEMO['publish_delay_per_worker'] * worker_number()
        planned = (f'{len(result["plan"])} tasks planned' if result['success']
                   else 'no plan found')
        activity('planned', f'{task["scenario"]}: {planned}; sending the hash set in {delay:g} s',
                 request_id=task['request_id'])
        time.sleep(delay)
        with gate_lock:
            if gen != gate['gen'] or mode['suspended'] or mode['hung']:
                return                     # superseded or suspended meanwhile
            # register before publishing: no race with the voter's confirmation
            gate['pending'] = {'rid': task['request_id'], 'task': task, 'stage': 'voter'}
        sent, fault = result, {}
        if mode['corrupt_next'] and result['hashes']:
            mode['corrupt_next'] = False
            sent = corrupt(result)
            h = result['hashes'][len(result['hashes']) // 2]
            fault = {'test_fault': 'corrupted_transmission', 'task_id': h['task_id']}
        client.publish(TOPIC_PLAN_RESULT, json.dumps(sent), qos=1)
        activity('awaiting_vote', 'hash set sent' + (
            f' (test fault: hash of {fault["task_id"]} altered in transmission)' if fault else '')
            + '; waiting for the voter', request_id=task['request_id'], **fault)
        status = f'{len(result["plan"])} tasks' if result['success'] else 'NO PLAN'
        log(f'input_task #{result["request_id"]} {result["scenario"]}: {status} '
            f'in {result["planning_ms"]:.2f} ms (+{calc:g} s simulated), sent after {delay:.1f} s')
        executor.emit(task['request_id'], 'awaiting_vote',
                      plan=result['plan'], state=task['state'])

    def voter_confirmed(msg):
        """voter/confirmed: send the confirmed plan to the dispatcher."""
        with gate_lock:
            p = gate['pending']
            if not p or p['rid'] != msg['request_id'] or p['stage'] != 'voter':
                return                     # not the plan this worker is waiting with
            p['stage'] = 'dispatcher'
        rid = msg['request_id']
        client.publish(TOPIC_WORKER_PLAN, json.dumps({
            'request_id': rid, 'worker_id': WORKER_ID, 'scenario': msg.get('scenario'),
            'plan': msg['confirmed_plan'], 'ts': time.time()}), qos=1)
        log(f'voter confirmed {rid}: plan sent to the dispatcher')
        activity('awaiting_dispatcher', 'voter confirmed: plan sent to the dispatcher; '
                 'waiting for the rule check', request_id=rid)
        executor.emit(rid, 'awaiting_dispatcher')

    def dispatcher_confirmed(msg):
        """dispatcher/confirmed: the rule check passed, execution may start."""
        with gate_lock:
            p = gate['pending']
            if not p or p['rid'] != msg['request_id'] or p['stage'] != 'dispatcher':
                return
            gate['pending'] = None
        log(f'dispatcher confirmed {msg["request_id"]}: executing the plan')
        executor.start(dict(p['task'], _confirmed=True), msg['plan'])

    def restart(text='restart signal received: exiting', **fields):
        log(f'{text}: restarting')
        activity('restarting', text, **fields).wait_for_publish(1)
        time.sleep(0.2)               # let the log line flush
        os._exit(1)                   # broker publishes the "offline" last will;
                                      # Docker (restart: unless-stopped) restarts us

    def execution_activity(event, fields):
        """The worker's activity during the execution of a confirmed plan."""
        if event == 'start':
            activity('executing', f'rule check passed: executing {len(fields.get("plan", []))} '
                     f'steps')
        elif event == 'end' and not (mode['suspended'] or mode['hung']):
            st = fields.get('status')
            if st == 'success':
                activity('executed', 'plan executed; waiting for an input task')
            elif st == 'failed':
                activity('execution_failed', f'execution failed at T{fields.get("step", 0):02d}: '
                         f'preconditions do not hold')
            elif st == 'aborted' and fields.get('reason') != 'new input task':
                activity('aborted', f'execution aborted: {fields.get("reason")}')
            elif st == 'no_plan':
                activity('idle', 'nothing to execute; waiting for an input task')

    executor.on_event = execution_activity

    def on_message(c, userdata, msg):
        if msg.topic == TOPIC_RESET:
            threading.Thread(target=reset_exit, args=(log,), daemon=True).start()
            return
        if msg.topic == TOPIC_CONFIG:
            apply_config(msg.payload)
            log(f'config: {CONFIG}')
            return
        if msg.topic in (TOPIC_VOTER_CONFIRMED, TOPIC_DISPATCHER_CONFIRMED):
            try:
                data = json.loads(msg.payload)
                if msg.topic == TOPIC_VOTER_CONFIRMED:
                    voter_confirmed(data)
                else:
                    dispatcher_confirmed(data)
            except (ValueError, KeyError) as e:
                log(f'invalid confirmation: {e!r}')
            return
        if msg.topic == topic_restart(WORKER_ID):
            threading.Thread(target=restart, daemon=True).start()
            return
        if msg.topic == topic_fault(WORKER_ID):
            fault = msg.payload.decode(errors='replace').strip()
            if msg.retain or not mode['started']:   # retained: set before this start-up
                mode['startup_fault'] = fault or None
                startup_changed.set()
                return
            if fault in ('heartbeat_failure', 'restart_failure'):
                mode['hung'] = True
                log(f'TEST CASE: {fault} (no more heartbeats or planning)')
                activity('hung', f'no heartbeats, no planning '
                         f'(test fault: {fault.replace("_", " ")})', test_fault=fault)
            elif fault == 'corrupted_transmission':
                mode['corrupt_next'] = True
                log('TEST CASE: the next hash set is corrupted in transmission')
            elif fault == 'init_failure':
                log('TEST CASE: init failure: restarting into a start-up that never completes')
                threading.Thread(target=restart, daemon=True,
                                 args=('restarting (test fault: init failure)',),
                                 kwargs={'test_fault': fault}).start()
            return
        if not mode['started']:
            return                         # start-up not completed: ignore everything else
        if msg.topic == TOPIC_NODE_FAILURE:
            node = json.loads(msg.payload).get('node', '?')
            mode['failed'].add(node)
            mode['suspended'] = True
            with gate_lock:                # a waiting plan is dropped (reset)
                gate['pending'] = None
                gate['gen'] += 1
            log(f'node failure of {node}: suspended, resetting')
            if node != WORKER_ID and not mode['hung']:
                activity('suspended', f'suspended after the node failure of {node}: '
                         f'waiting for its ready message', failed=sorted(mode['failed']))
            threading.Thread(target=executor.abort, args=(f'node failure: {node}',),
                             daemon=True).start()
            return
        if msg.topic == TOPIC_SYSTEM_READY:
            node = json.loads(msg.payload).get('node')
            if node not in mode['failed']:
                return                     # a start-up that ends no suspension
            mode['failed'].discard(node)
            if mode['failed']:
                rest = ", ".join(sorted(mode["failed"]))
                log(f'{node} ready; still waiting for {rest}')
                activity('suspended', f'{node} ready; still waiting for {rest}',
                         failed=sorted(mode['failed']))
                return
            mode['suspended'] = False
            log(f'{node} ready: resuming')
            activity('idle', f'{node} ready: resumed; waiting for an input task')
            return
        if mode['hung'] or mode['suspended']:
            log(f'input task ignored ({"hung" if mode["hung"] else "suspended"})')
            return
        try:
            task = json.loads(msg.payload)
            result = plan_request(task, WORKER_ID)
        except (ValueError, KeyError, TypeError) as e:
            log(f'invalid input_task: {e!r}')
            return
        except RuntimeError as e:          # planner cross-check failed
            log(f'planning error: {e}')
            return
        with gate_lock:                    # a new task supersedes a waiting one
            gate['pending'] = None
            gate['gen'] += 1
            gen = gate['gen']
        executor.abort('new input task')   # synchronous: must finish before a new start
        # in a thread: the publish delay must not block the MQTT callbacks
        threading.Thread(target=publish_result, args=(task, result, gen), daemon=True).start()

    def on_disconnect(c, userdata, flags, reason_code, properties):
        log(f'disconnected: {reason_code}')

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
    client.loop_start()          # network thread; reconnects automatically

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())   # docker stop
    signal.signal(signal.SIGINT, lambda *_: stop.set())    # Ctrl+C

    # --- start-up: a retained test-case fault decides how it ends ----------------
    deadline = time.monotonic() + 30
    while not client.is_connected() and time.monotonic() < deadline and not stop.is_set():
        stop.wait(0.1)
    activity('starting', 'starting up')
    stop.wait(STARTUP_WAIT)                # retained fault, if any, arrives on subscribe
    if mode['startup_fault'] == 'restart_failure':
        log('TEST CASE: restart failure: start-up aborted before going online')
        activity('start_failed', 'start-up aborted before going online (test fault: '
                 'restart failure): exiting', test_fault='restart_failure').wait_for_publish(2)
        client.disconnect()
        os._exit(1)
    if mode['startup_fault'] == 'init_failure':
        log('TEST CASE: init failure: start-up hangs (no status, no heartbeat)')
        activity('starting', 'start-up hangs (test fault: init failure): not online, '
                 'no heartbeats', test_fault='init_failure')
        while mode['startup_fault'] == 'init_failure' and not stop.is_set():
            startup_changed.wait(0.5)
            startup_changed.clear()
        log('init failure cleared: completing the start-up')
    mode['started'] = True
    client.publish(TOPIC_STATUS, 'online', qos=1, retain=True)
    # ready: after a restart this ends the suspension of the other components
    client.publish(TOPIC_SYSTEM_READY, json.dumps(
        {'by': WORKER_ID, 'node': WORKER_ID, 'reason': f'{WORKER_ID} started',
         'ts': time.time()}), qos=1)
    log('start-up completed: ready sent')
    activity('idle', 'started: ready sent; waiting for an input task')

    started = time.time()
    seq = 0
    log(f'domain "{domain}" loaded, heartbeat every {INTERVAL}s on {TOPIC_HEARTBEAT}')
    while not stop.is_set():
        if client.is_connected() and not mode['hung']:
            beat = {
                'worker_id': WORKER_ID,
                'seq': seq,
                'ts': time.time(),
                'uptime_s': round(time.time() - started, 1),
                'domain': domain,
                'status': 'alive',
            }
            client.publish(TOPIC_HEARTBEAT, json.dumps(beat), qos=0)
            seq += 1
        stop.wait(INTERVAL)

    log('shutting down')
    if client.is_connected():
        client.publish(TOPIC_STATUS, 'offline', qos=1, retain=True).wait_for_publish(2)
    client.disconnect()
    client.loop_stop()


if __name__ == '__main__':
    main()
