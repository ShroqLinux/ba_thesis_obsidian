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
    system/ready                  subscribed: resume (voter has restarted)
    sead/workers/<id>/restart     subscribed: restart this worker (the
                                  process exits; Docker restarts the container)
    sead/workers/<id>/fault       subscribed: fault injection for testing;
                                  "hang" stops heartbeats and planning
    sead/workers/<id>/heartbeat   JSON, QoS 0, every HEARTBEAT_INTERVAL s
    sead/workers/<id>/status      "online" / "offline", retained, QoS 1.
                                  "offline" is also the MQTT last will, so the
                                  broker publishes it if the worker dies.

Environment:
    MQTT_HOST           broker host            (default: localhost)
    MQTT_PORT           broker port            (default: 1883)
    WORKER_ID           worker id              (default: hostname)
    HEARTBEAT_INTERVAL  seconds between beats  (default: 1.0)
    EXEC_STEP_DELAY     seconds per executed plan step (default: 1.0)
"""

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
                      TOPIC_SYSTEM_READY, topic_restart, topic_fault)
from planner import plan_request, execute_plan

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
WORKER_ID = os.environ.get('WORKER_ID') or socket.gethostname()
INTERVAL = float(os.environ.get('HEARTBEAT_INTERVAL', '1.0'))
STEP_DELAY = float(os.environ.get('EXEC_STEP_DELAY', '1.0'))

TOPIC_HEARTBEAT = f'sead/workers/{WORKER_ID}/heartbeat'
TOPIC_STATUS = f'sead/workers/{WORKER_ID}/status'
TOPIC_EXEC = f'sead/workers/{WORKER_ID}/execution'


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

    def _run(self, task, plan, cancel):
        rid = task['request_id']

        def emit(event, **fields):
            if event == 'end' and fields.get('status') == 'aborted':
                fields['reason'] = self.abort_reason
            msg = dict(request_id=rid, worker_id=WORKER_ID, event=event,
                       ts=time.time(), **fields)
            self.client.publish(TOPIC_EXEC, json.dumps(msg), qos=1)
            if event in ('failed', 'end'):
                log(f'execution {rid}: {event} {fields.get("status", "")}'.rstrip())

        execute_plan(task, [tuple(a) for a in plan], STEP_DELAY, emit, cancel)


def main():
    gtpyhop.verbose = 0
    domain = gtpyhop.current_domain.__name__

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'worker-{WORKER_ID}')
    client.will_set(TOPIC_STATUS, 'offline', qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    executor = Executor(client)
    mode = {'suspended': False, 'hung': False}

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log(f'connect failed: {reason_code}')
            return
        log(f'connected to {MQTT_HOST}:{MQTT_PORT}')
        c.publish(TOPIC_STATUS, 'online', qos=1, retain=True)
        c.subscribe([(TOPIC_INPUT_TASK, 1), (TOPIC_NODE_FAILURE, 1), (TOPIC_SYSTEM_READY, 1),
                     (topic_restart(WORKER_ID), 1), (topic_fault(WORKER_ID), 1)])

    def restart():
        log('restart signal received: restarting')
        time.sleep(0.2)               # let the log line flush
        os._exit(1)                   # broker publishes the "offline" last will;
                                      # Docker (restart: unless-stopped) restarts us

    def on_message(c, userdata, msg):
        if msg.topic == topic_restart(WORKER_ID):
            threading.Thread(target=restart, daemon=True).start()
            return
        if msg.topic == topic_fault(WORKER_ID):
            fault = msg.payload.decode(errors='replace').strip()
            if fault == 'hang':
                mode['hung'] = True
                log('FAULT INJECTED: hang (no more heartbeats or planning)')
            return
        if msg.topic == TOPIC_NODE_FAILURE:
            node = json.loads(msg.payload).get('node', '?')
            mode['suspended'] = True
            log(f'node failure of {node}: suspended, resetting')
            threading.Thread(target=executor.abort, args=(f'node failure: {node}',),
                             daemon=True).start()
            return
        if msg.topic == TOPIC_SYSTEM_READY:
            if mode['suspended']:
                log('system ready: resuming')
            mode['suspended'] = False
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
        c.publish(TOPIC_PLAN_RESULT, json.dumps(result), qos=1)
        status = f'{len(result["plan"])} tasks' if result['success'] else 'NO PLAN'
        log(f'input_task #{result["request_id"]} {result["scenario"]}: {status} '
            f'in {result["planning_ms"]:.2f} ms')
        executor.start(task, result['plan'])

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
