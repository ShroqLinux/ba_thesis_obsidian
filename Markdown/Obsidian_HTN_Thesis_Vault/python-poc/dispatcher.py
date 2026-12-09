"""
Dispatcher: publishes the ready SEAD scenarios, one at a time, on the
`input_task` topic. Each worker node plans for every input task it receives.

The dispatcher is a long-running service controlled over MQTT:

    dispatcher/control  in   "start", "stop", "loop on" or "loop off" (e.g. from the web UI)
    dispatcher/status   out  JSON, retained: current state and progress
                             (last will: {"state": "offline"})

A run: wait until every expected worker is sending heartbeats (so no input
task is published before the workers are subscribed), then send the
scenarios in MISSION_ORDER with DISPATCH_INTERVAL seconds in between. "stop"
aborts a run between two input tasks; "start" during a run is ignored.

Node failure (system/node_failure): the dispatcher suspends and sends
nothing until system/ready (broadcast by the voter after its restart). It
then waits for all workers again and, if the task in flight when the
failure happened has no voter verdict, re-sends it (request id
"<run_id>-<index>r<n>") before continuing the run.

Every run gets a run_id; request ids are "<run_id>-<index>", so they stay
unique across runs and dispatcher restarts.

Environment:
    MQTT_HOST           broker host                          (default: localhost)
    MQTT_PORT           broker port                          (default: 1883)
    EXPECTED_WORKERS    comma-separated worker ids to wait for
                                                (default: worker-1,worker-2,worker-3)
    WAIT_TIMEOUT        max seconds to wait for the workers  (default: 60)
    DISPATCH_INTERVAL   seconds between input tasks          (default: 10)
    AUTO_START          start a run on startup: true/false   (default: false)
    LOOP                repeat runs until stopped: true/false (default: false;
                        can be toggled at runtime with "loop on"/"loop off")
"""

import json
import os
import signal
import threading
import time

import paho.mqtt.client as mqtt

import sead_htn
from protocol import (TOPIC_INPUT_TASK, TOPIC_HEARTBEAT, TOPIC_DISPATCHER_CONTROL,
                      TOPIC_DISPATCHER_STATUS, TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY,
                      TOPIC_VOTER_EVENTS, make_input_task)

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
EXPECTED = [w.strip() for w in
            os.environ.get('EXPECTED_WORKERS', 'worker-1,worker-2,worker-3').split(',')
            if w.strip()]
WAIT_TIMEOUT = float(os.environ.get('WAIT_TIMEOUT', '60'))
INTERVAL = float(os.environ.get('DISPATCH_INTERVAL', '10'))
AUTO_START = os.environ.get('AUTO_START', 'false').lower() in ('1', 'true', 'yes')
LOOP = os.environ.get('LOOP', 'false').lower() in ('1', 'true', 'yes')
ALIVE_WINDOW = 3.0           # a worker counts as alive if it beat within this (s)

# Ready scenarios (all produce a plan), in a plausible order for a SEAD
# campaign:
#   1. emitting      first sortie: radar1 in area_a is active -> passive search
#   2. silent        radar1 has gone silent (emission control) -> decoy search
#   3. area_b        the mobile radar1 has relocated to area_b, still silent
#   4. backup_drone  uav1 is down for maintenance after three sorties; the
#                    backup uav2 attacks radar1, active again in area_a
#   5. second_radar  radar1 is suppressed; uav1 moves on to radar2 in area_c
# Left out: not_ready (no plan exists) and shutdown (same plan as emitting;
# it only differs in a world event during execution).
MISSION_ORDER = ['emitting', 'silent', 'area_b', 'backup_drone', 'second_radar']


def log(msg):
    print(f'[dispatcher] {msg}', flush=True)


class Dispatcher:
    def __init__(self, client):
        self.client = client
        self.lock = threading.Lock()
        self.last_beat = {}              # worker_id -> monotonic time
        self.thread = None
        self.stop_run = threading.Event()
        self.status = {'state': 'idle', 'run_id': None, 'dispatched': [],
                       'message': 'waiting for start'}
        self.suspended = threading.Event()     # set while the system is suspended
        self.interrupted = threading.Event()   # a node failure happened during a run
        self.state_before_suspend = 'idle'
        self.verdicts = {}                     # request_id -> voter state
        self.loop = LOOP                       # repeat the run until stopped

    # --- node failure / system ready ------------------------------------------

    def node_failure(self, node):
        if not self.suspended.is_set():
            self.state_before_suspend = self.status['state']
        self.suspended.set()
        self.interrupted.set()
        log(f'node failure of {node}: suspended, sending nothing')
        self.publish_status(state='suspended',
                            message=f'suspended: node failure of {node}; waiting for system ready')

    def system_ready(self, reason):
        if not self.suspended.is_set():
            return
        self.suspended.clear()
        log(f'system ready ({reason}): resuming')
        if self.thread and self.thread.is_alive():
            self.publish_status(message='system ready: resuming')
        else:
            self.interrupted.clear()
            self.publish_status(state=self.state_before_suspend, message='system ready')

    def voter_event(self, ev):
        with self.lock:
            self.verdicts[ev['request_id']] = ev['state']
            while len(self.verdicts) > 500:
                self.verdicts.pop(next(iter(self.verdicts)))

    # --- status ---------------------------------------------------------------

    def publish_status(self, **changes):
        with self.lock:
            self.status.update(changes)
            msg = dict(self.status,
                       order=[{'key': k, 'title': sead_htn.SCENARIOS[k]['title']}
                              for k in MISSION_ORDER],
                       expected_workers=EXPECTED, interval_s=INTERVAL, loop=self.loop,
                       ts=time.time())
        self.client.publish(TOPIC_DISPATCHER_STATUS, json.dumps(msg), qos=1, retain=True)

    # --- inputs ---------------------------------------------------------------

    def heartbeat(self, worker_id):
        with self.lock:
            self.last_beat[worker_id] = time.monotonic()

    def control(self, command):
        if command == 'start':
            if self.thread and self.thread.is_alive():
                log('start ignored: a run is already active')
                return
            self.stop_run = threading.Event()
            self.thread = threading.Thread(target=self._run_loop, args=(self.stop_run,),
                                           daemon=True)
            self.thread.start()
        elif command in ('loop on', 'loop off'):
            self.loop = command == 'loop on'
            log(f'loop {"enabled" if self.loop else "disabled"}')
            self.publish_status()
        elif command == 'stop':
            if self.thread and self.thread.is_alive():
                log('stop requested')
                self.stop_run.set()
            else:
                log('stop ignored: no active run')
        else:
            log(f'unknown command {command!r}')

    # --- a run ----------------------------------------------------------------

    def _alive_workers(self):
        now = time.monotonic()
        with self.lock:
            return {w for w, t in self.last_beat.items() if now - t <= ALIVE_WINDOW}

    def _wait_resumed(self, stop):
        """Block while the system is suspended. False if the run was stopped."""
        while self.suspended.is_set():
            if stop.wait(0.2):
                return False
        return True

    def _wait_workers(self, stop):
        """Wait until every expected worker sends heartbeats.
        Returns 'ok', 'stopped' or 'suspended'."""
        self.publish_status(state='waiting',
                            message=f'waiting for workers: {", ".join(EXPECTED)}')
        deadline = time.monotonic() + WAIT_TIMEOUT
        while not set(EXPECTED) <= self._alive_workers():
            if stop.wait(0.5):
                return 'stopped'
            if self.suspended.is_set():
                return 'suspended'
            if time.monotonic() >= deadline:
                missing = sorted(set(EXPECTED) - self._alive_workers())
                log(f'timeout: no heartbeat from {", ".join(missing)}; dispatching anyway')
                break
        return 'ok'

    def _pause(self, stop, seconds, until=None):
        """Wait up to `seconds`. Returns 'stopped', 'interrupted' (node
        failure), 'done' (until() became true) or 'elapsed'."""
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if stop.wait(0.1):
                return 'stopped'
            if self.interrupted.is_set():
                return 'interrupted'
            if until and until():
                return 'done'
        return 'elapsed'

    def _run_loop(self, stop):
        """One run, or with loop enabled, one cycle after another until
        stopped (unticking loop lets the current cycle finish)."""
        cycle = 0
        while True:
            cycle += 1
            state, message = self._run(stop, cycle)
            if state == 'stopped' or not self.loop:
                return self._finish(state, message)
            log(f'cycle {cycle} finished; loop: next cycle in {INTERVAL:g}s')
            self.publish_status(state='running',
                                message=f'cycle {cycle} done; next cycle in {INTERVAL:g}s (loop)')
            if self._pause(stop, INTERVAL) == 'stopped':
                return self._finish('stopped', f'stopped after cycle {cycle}')

    def _run(self, stop, cycle=1):
        """Dispatch MISSION_ORDER once. Returns (state, message)."""
        run_id = str(int(time.time()))
        log(f'run {run_id} started (cycle {cycle})')
        self.publish_status(state='waiting', run_id=run_id, dispatched=[], cycle=cycle)
        n = len(MISSION_ORDER)
        dispatched, attempts = [], {}
        i, need_workers = 0, True

        def stopped():
            return 'stopped', f'stopped after {len({d["index"] for d in dispatched})} of {n}'

        while True:
            # suspended by a node failure: send nothing until system/ready
            if not self._wait_resumed(stop):
                return stopped()
            if self.interrupted.is_set():
                self.interrupted.clear()
                need_workers = True
                if dispatched:
                    last = dispatched[-1]
                    verdict = self.verdicts.get(last['request_id'])
                    if verdict not in ('confirmed', 'no_plan'):
                        i = last['index']
                        log(f'resuming: re-sending interrupted task {last["key"]} '
                            f'(voter verdict: {verdict or "none"})')
            if i >= n:
                break
            if need_workers:
                r = self._wait_workers(stop)
                if r == 'stopped':
                    return stopped()
                if r == 'suspended':
                    continue
                need_workers = False

            key = MISSION_ORDER[i]
            sc = sead_htn.SCENARIOS[key]
            k = attempts.get(i, 0)
            attempts[i] = k + 1
            request_id = f'{run_id}-{i}' if k == 0 else f'{run_id}-{i}r{k}'
            msg = make_input_task(request_id, key, 'dispatcher', run_id)
            self.client.publish(TOPIC_INPUT_TASK, json.dumps(msg), qos=1).wait_for_publish(5)
            dispatched.append({'index': i, 'key': key, 'request_id': request_id,
                               'resent': k > 0})
            log(f'input_task {request_id}: {key} ({sc["title"]}) -> {msg["mission"]}')
            self.publish_status(state='running', dispatched=list(dispatched),
                                message=f'dispatched {i + 1} of {n}' +
                                        (' (re-sent after node failure)' if k else ''))
            i += 1
            if i < n:
                r = self._pause(stop, INTERVAL)
            else:   # last task: wait for its verdict, so a failure can still re-send it
                r = self._pause(stop, INTERVAL, until=lambda rid=request_id:
                                self.verdicts.get(rid) not in (None, 'waiting', 'receiving'))
            if r == 'stopped':
                return stopped()

        return 'finished', f'all {n} scenarios dispatched' + (f' (cycle {cycle})' if cycle > 1 else '')

    def _finish(self, state, message):
        log(f'run {self.status.get("run_id")} {state}: {message}')
        self.publish_status(state=state, message=message)


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='sead-dispatcher')
    client.will_set(TOPIC_DISPATCHER_STATUS, json.dumps({'state': 'offline'}),
                    qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    dispatcher = Dispatcher(client)
    connected_once = threading.Event()

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log(f'connect failed: {reason_code}')
            return
        log(f'connected to {MQTT_HOST}:{MQTT_PORT}')
        c.subscribe([(TOPIC_HEARTBEAT, 0), (TOPIC_DISPATCHER_CONTROL, 1),
                     (TOPIC_NODE_FAILURE, 1), (TOPIC_SYSTEM_READY, 1), (TOPIC_VOTER_EVENTS, 1)])
        dispatcher.publish_status()
        connected_once.set()

    def on_message(c, userdata, msg):
        if msg.topic == TOPIC_DISPATCHER_CONTROL:
            command = msg.payload.decode(errors='replace').strip().lower()
            log(f'control: {command}')
            dispatcher.control(command)
        elif msg.topic in (TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY, TOPIC_VOTER_EVENTS):
            try:
                data = json.loads(msg.payload)
            except ValueError:
                return
            if msg.topic == TOPIC_NODE_FAILURE:
                dispatcher.node_failure(data.get('node', '?'))
            elif msg.topic == TOPIC_SYSTEM_READY:
                dispatcher.system_ready(data.get('reason', ''))
            else:
                dispatcher.voter_event(data)
        else:
            dispatcher.heartbeat(msg.topic.split('/')[2])

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
    client.loop_start()

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    if AUTO_START and connected_once.wait(30):
        dispatcher.control('start')
    log(f'ready; send "start"/"stop" on {TOPIC_DISPATCHER_CONTROL}')
    stop.wait()

    log('shutting down')
    dispatcher.stop_run.set()
    if client.is_connected():
        client.publish(TOPIC_DISPATCHER_STATUS, json.dumps({'state': 'offline'}),
                       qos=1, retain=True).wait_for_publish(2)
    client.disconnect()
    client.loop_stop()


if __name__ == '__main__':
    main()
