"""
SEAD HTN worker node.

Loads the SEAD HTN domain (sead_htn.py) and publishes a periodic heartbeat
over MQTT so that other components (voter, monitor, web UI) can tell which
workers are alive.

Topics (WORKER_ID defaults to the container hostname):
    sead/workers/<id>/heartbeat   JSON, QoS 0, every HEARTBEAT_INTERVAL s
    sead/workers/<id>/status      "online" / "offline", retained, QoS 1.
                                  "offline" is also the MQTT last will, so the
                                  broker publishes it if the worker dies.

Environment:
    MQTT_HOST           broker host            (default: localhost)
    MQTT_PORT           broker port            (default: 1883)
    WORKER_ID           worker id              (default: hostname)
    HEARTBEAT_INTERVAL  seconds between beats  (default: 1.0)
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

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
WORKER_ID = os.environ.get('WORKER_ID') or socket.gethostname()
INTERVAL = float(os.environ.get('HEARTBEAT_INTERVAL', '1.0'))

TOPIC_HEARTBEAT = f'sead/workers/{WORKER_ID}/heartbeat'
TOPIC_STATUS = f'sead/workers/{WORKER_ID}/status'


def log(msg):
    print(f'[{WORKER_ID}] {msg}', flush=True)


def main():
    gtpyhop.verbose = 0
    domain = gtpyhop.current_domain.__name__

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'worker-{WORKER_ID}')
    client.will_set(TOPIC_STATUS, 'offline', qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=10)

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log(f'connect failed: {reason_code}')
            return
        log(f'connected to {MQTT_HOST}:{MQTT_PORT}')
        c.publish(TOPIC_STATUS, 'online', qos=1, retain=True)

    def on_disconnect(c, userdata, flags, reason_code, properties):
        log(f'disconnected: {reason_code}')

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
    client.loop_start()          # network thread; reconnects automatically

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())   # docker stop
    signal.signal(signal.SIGINT, lambda *_: stop.set())    # Ctrl+C

    started = time.time()
    seq = 0
    log(f'domain "{domain}" loaded, heartbeat every {INTERVAL}s on {TOPIC_HEARTBEAT}')
    while not stop.is_set():
        if client.is_connected():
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
