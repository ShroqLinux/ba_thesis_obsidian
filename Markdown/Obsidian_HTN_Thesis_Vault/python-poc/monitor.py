"""
Heartbeat monitor.

Subscribes to the workers' heartbeats and keeps one timer per worker. Every
heartbeat resets that worker's timer to MONITOR_TIMEOUT seconds. When a timer
expires, the monitor
  1. sends the affected worker a restart signal, and
  2. broadcasts ONE node-failure message, on which voter, dispatcher and
     workers suspend (see voter.py for how the system resumes).
A failed worker stays failed until it has restarted and sent system/ready
(heartbeats alone do not end the failure); the monitor then publishes that
it has recovered and starts timing it again.

Topics:
    in   sead/workers/+/heartbeat      heartbeats from the workers
    out  sead/workers/<id>/restart     JSON, QoS 1, to the failed worker
    out  system/node_failure           JSON, QoS 1, broadcast on timer expiry
    in   system/ready                  a worker completed its start-up
    out  sead/monitor/worker_recovered JSON, QoS 1, on ready from a failed worker
    out  sead/monitor/status           "online" / "offline", retained (offline = last will)
    out  sead/activity/monitor         JSON, retained: what the monitor is doing (see
                                       protocol.Activity), published on every change
    in   system/reset                  full reset: exit (Docker restarts it)
    in   sead/monitor/restart          restart the monitor (test case "unsuccessful
                                       node initialization"): the process exits and
                                       Docker restarts it with no timers

Environment:
    MQTT_HOST        broker host                  (default: localhost)
    MQTT_PORT        broker port                  (default: 1883)
    MONITOR_TIMEOUT  seconds without a heartbeat  (default: 5.0)
"""

import json
import os
import signal
import threading
import time

import paho.mqtt.client as mqtt

from protocol import (TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY, TOPIC_MONITOR_RESTART, TOPIC_MONITOR_STATUS,
                      TOPIC_RESET, reset_exit, topic_restart, Activity)

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
TIMEOUT = float(os.environ.get('MONITOR_TIMEOUT', '5.0'))
TICK = 0.1                   # how often deadlines are checked (s)

TOPIC_HEARTBEAT = 'sead/workers/+/heartbeat'
TOPIC_RECOVERED = 'sead/monitor/worker_recovered'


def log(msg):
    print(f'[monitor] {msg}', flush=True)


class Monitor:
    def __init__(self, client):
        self.client = client
        self.lock = threading.Lock()
        # worker_id -> {'deadline': monotonic time, 'failed': bool,
        #               'last': last heartbeat payload, 'received': wall time}
        self.workers = {}
        self.activity = Activity(client, 'monitor')

    def watching(self):
        """One line: which workers are timed and which have failed (lock held)."""
        ok, failed = self.timed()
        text = (f'watching {", ".join(ok)} (timer {TIMEOUT:g} s)' if ok
                else 'no timers: waiting for heartbeats')
        return text + (f'; failed: {", ".join(failed)}' if failed else '')

    def timed(self):
        """(workers with a running timer, failed workers) (lock held)."""
        return (sorted(w for w, x in self.workers.items() if not x['failed']),
                sorted(w for w, x in self.workers.items() if x['failed']))

    def report(self, state, text, **fields):
        """Activity with the watched / failed workers as fields (lock held)."""
        ok, failed = self.timed()
        self.activity(state, text, watching=ok, failed=failed, **fields)

    def heartbeat(self, worker_id, beat):
        """Called for every heartbeat: (re)start the worker's timer. A failed
        worker stays failed until its ready message (see ready())."""
        with self.lock:
            w = self.workers.get(worker_id)
            if w is not None and w['failed']:
                w.update(last=beat, received=time.time())
                return
            self.workers[worker_id] = {'deadline': time.monotonic() + TIMEOUT,
                                       'failed': False, 'last': beat,
                                       'received': time.time()}
            if w is None:
                log(f'new worker {worker_id}, timer {TIMEOUT}s started')
                self.report('watching', self.watching())

    def ready(self, worker_id):
        """system/ready: a failed worker has restarted -> recovered, timer restarted."""
        with self.lock:
            w = self.workers.get(worker_id)
            if w is None or not w['failed']:
                return
            w.update(failed=False, deadline=time.monotonic() + TIMEOUT)
            beat = w['last'] or {}
            self.report('recovered', f'{worker_id} ready after restart: timer restarted; '
                        + self.watching(), worker=worker_id)
        log(f'worker {worker_id} RECOVERED: ready received, timer {TIMEOUT}s restarted')
        self._publish(TOPIC_RECOVERED, worker_id, beat, 'ready after restart')

    def check(self):
        """Called every TICK: report each worker whose timer has expired."""
        now = time.monotonic()
        expired = []
        with self.lock:
            for wid, w in self.workers.items():
                if not w['failed'] and now >= w['deadline']:
                    w['failed'] = True
                    expired.append((wid, w['last'], w['received']))
        for wid, beat, received in expired:
            log(f'worker {wid} FAILED: no heartbeat for {TIMEOUT}s '
                f'(last seq {beat.get("seq")})')
            self._publish(topic_restart(wid), wid, beat, 'heartbeat timeout: restart',
                          last_received=received)
            self._publish(TOPIC_NODE_FAILURE, wid, beat, 'heartbeat timeout',
                          last_received=received)
            log(f'restart signal sent to {wid}; node failure broadcast')
            with self.lock:
                self.report('timeout', f'{wid}: no heartbeat for {TIMEOUT:g} s; restart '
                            f'signal and node failure sent; {self.watching()}', worker=wid)

    def _publish(self, topic, worker_id, beat, reason, last_received=None):
        msg = {'worker_id': worker_id, 'node': worker_id, 'reason': reason,
               'timeout_s': TIMEOUT,
               'last_seq': beat.get('seq'), 'ts': time.time()}
        if last_received is not None:
            msg['last_heartbeat_ts'] = last_received
        self.client.publish(topic, json.dumps(msg), qos=1)


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='sead-monitor')
    client.will_set(TOPIC_MONITOR_STATUS, 'offline', qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    monitor = Monitor(client)
    started = threading.Event()

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log(f'connect failed: {reason_code}')
            return
        log(f'connected to {MQTT_HOST}:{MQTT_PORT}, timeout {TIMEOUT}s')
        c.subscribe([(TOPIC_HEARTBEAT, 0), (TOPIC_MONITOR_RESTART, 1), (TOPIC_RESET, 1),
                     (TOPIC_SYSTEM_READY, 1)])
        c.publish(TOPIC_MONITOR_STATUS, 'online', qos=1, retain=True)
        if not started.is_set():           # first connection after the start
            started.set()
            with monitor.lock:
                monitor.report('watching', 'started: no timers until the first heartbeats')

    def restart():
        """In its own thread, so the activity is sent before the exit."""
        log('restart requested: exiting (Docker restarts the monitor, all timers are lost)')
        monitor.activity('restarting', 'restart requested: exiting; all timers are lost'
                         ).wait_for_publish(1)
        time.sleep(0.2)
        os._exit(1)

    def on_message(c, userdata, msg):
        if msg.topic == TOPIC_RESET:
            reset_exit(log)
        if msg.topic == TOPIC_MONITOR_RESTART:
            threading.Thread(target=restart, daemon=True).start()
            return
        if msg.topic == TOPIC_SYSTEM_READY:
            try:
                monitor.ready(json.loads(msg.payload).get('node'))
            except (ValueError, AttributeError):
                log('ignoring malformed ready message')
            return
        worker_id = msg.topic.split('/')[2]
        try:
            beat = json.loads(msg.payload)
        except ValueError:
            log(f'ignoring malformed heartbeat on {msg.topic}')
            return
        monitor.heartbeat(worker_id, beat)

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
    client.loop_start()

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    while not stop.wait(TICK):
        monitor.check()

    log('shutting down')
    client.disconnect()
    client.loop_stop()


if __name__ == '__main__':
    main()
