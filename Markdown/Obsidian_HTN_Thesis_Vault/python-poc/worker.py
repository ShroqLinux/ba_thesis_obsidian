"""
SEAD HTN worker node.

Loads the SEAD HTN domain (sead_htn.py), publishes a periodic heartbeat
over MQTT so that other components (voter, monitor, web UI) can tell which
workers are alive, and plans for every input task from the dispatcher.

For every input task (the global state: initial state and high-level task)
the worker reads its own sensors (local state, see sensors.py), plans on
the global state with its local state added, and sends its task set to the
voter. Its part of the voting cycle ends there: the voter compiles the
final task plan and sends it to the dispatcher, which forwards it to the
actuators.

Topics (WORKER_ID defaults to the container hostname):
    input_task                    subscribed: input tasks from the dispatcher
    plan_result                   JSON, QoS 1: task set, plan and
                                  decomposition tree for each input task
                                  (see protocol.py)
    system/node_failure           subscribed: suspend -- drop the task set
                                  waiting to be sent, ignore input tasks
    system/ready                  published at the end of every start-up (JSON {node}):
                                  this worker is ready. Subscribed: resume once every
                                  failed node has sent it
    system/reset                  subscribed: full reset -> exit (Docker restarts it)
    sead/workers/<id>/restart     subscribed: restart this worker (the
                                  process exits; Docker restarts the container)
    sead/workers/<id>/fault       subscribed: test cases (test_cases.py):
                                  "heartbeat_failure"       stop heartbeats and planning
                                  "corrupted_transmission VAR"  alter local parameter VAR
                                                            of the next task set on its way
                                                            out, by 5 eps (out of tolerance)
                                  "restart_failure"         (retained) as heartbeat_failure;
                                                            every later start-up aborts
                                  "init_failure"            (retained) restart; the
                                                            start-up never completes
                                  "sensor_outlier VAR OFFSET"  shift sensor VAR by OFFSET
                                                            (its unit) for the next input
                                                            task: out of the voter's tolerance
                                  ""                        (retained) clear the fault
    sead/activity/<id>            JSON, retained: what this worker is doing (see
                                  protocol.Activity), published on every change; a
                                  report caused by a test-case fault names it
                                  ("test_fault" field)
    system/config                 subscribed (retained): demo mode
    sead/workers/<id>/heartbeat   JSON, QoS 0, every HEARTBEAT_INTERVAL s
    sead/workers/<id>/status      "online" / "offline", retained, QoS 1.
                                  "offline" is also the MQTT last will, so the
                                  broker publishes it if the worker dies.

The task set is sent PUBLISH_DELAY s after planning; demo mode adds a
stagger: worker-N sends after N * 3 s more. A new input task or a node
failure drops a task set that is still waiting to be sent.

Start-up: connect, then wait STARTUP_WAIT s for a retained fault (test
cases) before going online (status "online", heartbeats, planning).

Environment:
    MQTT_HOST           broker host            (default: localhost)
    MQTT_PORT           broker port            (default: 1883)
    WORKER_ID           worker id              (default: hostname)
    HEARTBEAT_INTERVAL  seconds between beats  (default: 1.0)
    STARTUP_WAIT        seconds the start-up waits for a retained fault (default: 1.0)
"""

import copy
import json
import os
import random
import signal
import socket
import threading
import time

import paho.mqtt.client as mqtt

import sead_htn                      # loads and registers the HTN domain
import sensors
from sead_htn import gtpyhop
from params import fmt, LOCAL
from protocol import (TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT, TOPIC_NODE_FAILURE,
                      TOPIC_SYSTEM_READY, TOPIC_CONFIG, CONFIG, DEMO, PUBLISH_DELAY,
                      apply_config, demo, topic_restart, topic_fault,
                      TOPIC_RESET, reset_exit, Activity)
from planner import plan_request

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
WORKER_ID = os.environ.get('WORKER_ID') or socket.gethostname()
INTERVAL = float(os.environ.get('HEARTBEAT_INTERVAL', '1.0'))
STARTUP_WAIT = float(os.environ.get('STARTUP_WAIT', '1.0'))

TOPIC_HEARTBEAT = f'sead/workers/{WORKER_ID}/heartbeat'
TOPIC_STATUS = f'sead/workers/{WORKER_ID}/status'

SENSOR_RNG = random.Random()        # this worker's own sensor errors


def worker_number():
    digits = ''.join(ch for ch in WORKER_ID if ch.isdigit())
    return int(digits) if digits else 1


def log(msg):
    print(f'[{WORKER_ID}] {msg}', flush=True)


def corrupt(result, var):
    """Test case "corrupted transmission": the plan is correct, but local
    parameter `var` of the task set is altered on its way to the voter, by
    5 eps of that parameter (a position along x, an angle modulo 360 deg).
    Returns the altered copy and the task it affects (None if no task of the
    plan has that parameter)."""
    result = copy.deepcopy(result)
    for t in result['tasks']:
        p = next((p for p in t['params'] if p['scope'] == 'local' and p['name'] == var), None)
        if p is None:
            continue
        off, v = 5 * LOCAL[var]['eps'], p['value']
        if isinstance(v, list):
            p['value'] = [round(v[0] + off, 1), v[1]]
        elif LOCAL[var]['kind'] == 'angle':
            p['value'] = round((v + off) % 360.0, 1) % 360.0
        else:
            p['value'] = round(v + off, 1)
        log(f'TEST CASE: {t["task_id"]} {t["name"]}: local parameter {var} corrupted in '
            f'transmission ({fmt(var, v)} -> {fmt(var, p["value"])})')
        return result, t
    log(f'TEST CASE: no task with local parameter {var}: task set sent unaltered')
    return result, None


def main():
    gtpyhop.verbose = 0
    domain = gtpyhop.current_domain.__name__

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'worker-{WORKER_ID}')
    client.will_set(TOPIC_STATUS, 'offline', qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    activity = Activity(client, WORKER_ID)
    mode = {'suspended': False, 'hung': False,
            'failed': set(),           # nodes reported failed; suspended until each is ready
            'started': False,          # start-up completed (online, heartbeats, planning)
            'startup_fault': None,     # retained fault seen during start-up
            'corrupt_next': None,      # test case: local parameter to corrupt in the next task set
            'outlier_next': None}      # test case: (sensor, offset) for the next input task
    startup_changed = threading.Event()
    gate = {'gen': 0}                  # bumped by every new task / suspension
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
                     (TOPIC_CONFIG, 1), (TOPIC_RESET, 1)])

    def publish_result(task, result, gen, fault=None):
        """Send the task set to the voter PUBLISH_DELAY s after planning
        (plus the demo stagger, if on)."""
        delay = PUBLISH_DELAY
        if demo():
            delay += DEMO['publish_delay_per_worker'] * worker_number()
        planned = (f'{len(result["plan"])} tasks planned' if result['success']
                   else 'no plan found')
        activity('planned', f'{task["scenario"]}: {planned}; sending the task set in {delay:g} s',
                 request_id=task['request_id'])
        time.sleep(delay)
        with gate_lock:
            if gen != gate['gen'] or mode['suspended'] or mode['hung']:
                return                     # superseded or suspended meanwhile
        sent, fault = result, dict(fault or {})
        if mode['corrupt_next'] and result['tasks']:
            mode['corrupt_next'] = False
            var, mode['corrupt_next'] = mode['corrupt_next'], None
            sent, t = corrupt(result, var)
            if t is not None:
                fault = {'test_fault': 'corrupted_transmission', 'task_id': t['task_id'],
                         'parameter': var}
        client.publish(TOPIC_PLAN_RESULT, json.dumps(sent), qos=1)
        note = (f' (test fault: {fault["task_id"]} {fault["parameter"]} altered in transmission)'
                if fault.get('test_fault') == 'corrupted_transmission'
                else f' (test fault: {fault["text"]})' if fault else '')
        fault.pop('text', None)
        activity('sent', 'task set sent to the voter' + note
            + '; waiting for the next input task', request_id=task['request_id'], **fault)
        status = f'{len(result["plan"])} tasks' if result['success'] else 'NO PLAN'
        log(f'input_task #{result["request_id"]} {result["scenario"]}: {status} '
            f'in {result["planning_ms"]:.2f} ms, sent after {delay:.1f} s')

    def restart(text='restart signal received: exiting', **fields):
        log(f'{text}: restarting')
        activity('restarting', text, **fields).wait_for_publish(1)
        time.sleep(0.2)               # let the log line flush
        os._exit(1)                   # broker publishes the "offline" last will;
                                      # Docker (restart: unless-stopped) restarts us

    def on_message(c, userdata, msg):
        if msg.topic == TOPIC_RESET:
            threading.Thread(target=reset_exit, args=(log,), daemon=True).start()
            return
        if msg.topic == TOPIC_CONFIG:
            apply_config(msg.payload)
            log(f'config: {CONFIG}')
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
            elif fault.split()[0:1] == ['corrupted_transmission']:
                var = (fault.split() + ['heading'])[1]
                if var in LOCAL:
                    mode['corrupt_next'] = var
                    log(f'TEST CASE: local parameter {var} of the next task set is corrupted '
                        f'in transmission')
                else:
                    log(f'invalid test fault {fault!r}')
            elif fault.startswith('sensor_outlier '):
                try:
                    _, var, offset = fault.split()
                    if var not in sensors.ERROR:
                        raise ValueError(var)
                    mode['outlier_next'] = (var, float(offset))
                    log(f'TEST CASE: sensor {var} shifted by {offset} for the next input task')
                except ValueError:
                    log(f'invalid test fault {fault!r}')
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
            with gate_lock:                # a task set waiting to be sent is dropped
                gate['gen'] += 1
            log(f'node failure of {node}: suspended, state cleared')
            if node != WORKER_ID and not mode['hung']:
                activity('suspended', f'suspended after the node failure of {node}: '
                         f'waiting for its ready message', failed=sorted(mode['failed']))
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
            local = sensors.read(task['scenario'], SENSOR_RNG)     # local state
            fault = None
            if mode['outlier_next']:       # test case: one sensor out of tolerance
                var, offset = mode['outlier_next']
                mode['outlier_next'] = None
                local = sensors.shift(local, var, offset)
                fault = {'test_fault': 'sensor_outlier', 'sensor': var, 'offset': offset,
                         'text': f'sensor {var} off by {offset:+g}'
                                 + ('°' if LOCAL[var]['unit'] == '°' else f' {LOCAL[var]["unit"]}')}
            result = plan_request(task, WORKER_ID, local)
        except (ValueError, KeyError, TypeError) as e:
            log(f'invalid input_task: {e!r}')
            return
        except RuntimeError as e:          # planner cross-check failed
            log(f'planning error: {e}')
            return
        log('sensors: ' + '; '.join(f'{var} {d} {fmt(var, v)}' for var, vals in local.items()
                                    for d, v in vals.items()))
        with gate_lock:                    # a new task supersedes a waiting one
            gate['gen'] += 1
            gen = gate['gen']
        # in a thread: the publish delay must not block the MQTT callbacks
        threading.Thread(target=publish_result, args=(task, result, gen, fault), daemon=True).start()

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
