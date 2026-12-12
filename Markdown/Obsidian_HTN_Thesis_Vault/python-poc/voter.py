"""
Atomic voter.

For every request the voter
  1. waits until it has received the per-task hash sets (plan_result) of ALL
     expected workers -- it starts waiting as soon as it sees the input_task,
  2. then matches the three hash sets task by task (position i of every set
     holds the hash of plan step i, see task_hash.py): a task passes if a
     majority of workers (2 of 3) produced the same hash,
  3. and only after the ENTIRE plan has been checked decides atomically:
     confirmed if every task passed, otherwise rejected. Dissenting workers
     are reported per task for diagnosis.
If not all hash sets arrive within VOTE_TIMEOUT seconds, the request is
"incomplete" and nothing is confirmed.

Node failure (system/node_failure from the monitor): the voter suspends,
discards every hash set it holds for undecided requests and clears its
state. It then waits (standby) until the failed worker has restarted and
sent system/ready, and resumes only then.

Demo mode (system/config): the match is revealed task by task ("checking",
1.5 s per task, hash sets awaited up to 25 s) and the verdict is still published only after the last
task.

Topics:
    in   input_task      start waiting for a request
    in   plan_result     hash sets from the workers
    in   system/node_failure   suspend, discard hash sets, restart
    in   system/reset    full reset: exit (Docker restarts it)
    in   system/ready    from a restarted worker: resume once every failed node is ready
    out  voter/events    JSON, QoS 1: the request's voter state after every
                         change (waiting -> receiving -> confirmed | rejected
                         | incomplete | no_plan)
    out  voter/confirmed JSON, QoS 1: sent ONLY when a plan is confirmed --
                         {request_id, confirmed_plan}; the workers start
                         executing on it (nothing is sent for other verdicts)
    out  voter/online    "online" / "offline", retained (offline = last will)
    out  sead/activity/voter  JSON, retained: what the voter is doing (see
                         protocol.Activity), published on every change

Environment:
    MQTT_HOST         broker host                        (default: localhost)
    MQTT_PORT         broker port                        (default: 1883)
    EXPECTED_WORKERS  comma-separated worker ids  (default: worker-1,worker-2,worker-3)
    VOTE_TIMEOUT      seconds to wait for all hash sets  (default: 15)
"""

import json
import os
import signal
import threading
import time
from collections import Counter

import paho.mqtt.client as mqtt

from protocol import (TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT, TOPIC_VOTER_EVENTS,
                      TOPIC_VOTER_ONLINE, TOPIC_VOTER_CONFIRMED, TOPIC_NODE_FAILURE,
                      TOPIC_SYSTEM_READY,
                      TOPIC_CONFIG, CONFIG, DEMO, apply_config, demo, TOPIC_RESET, reset_exit,
                      Activity)

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
EXPECTED = [w.strip() for w in
            os.environ.get('EXPECTED_WORKERS', 'worker-1,worker-2,worker-3').split(',')
            if w.strip()]
TIMEOUT = float(os.environ.get('VOTE_TIMEOUT', '15'))
MAX_REQUESTS = 200


def log(msg):
    print(f'[voter] {msg}', flush=True)


###############################################################################
# Matching (pure function, no MQTT)

def match(hash_sets, plan_found, expected):
    """Match the hash sets of all workers task by task.

    hash_sets   {worker_id: [{'task_id', 'name', 'params', 'hash'}, ...]}
    plan_found  {worker_id: bool}   whether the worker found a plan
    expected    list of worker ids (quorum = majority of them)

    Returns (verdict, tasks, confirmed_plan):
      verdict         'confirmed' | 'rejected' | 'no_plan'
      tasks           per position: task, votes per worker, agree/dissent, ok
      confirmed_plan  the majority plan if confirmed, else []
    The verdict is only decided after every position has been checked."""
    quorum = len(expected) // 2 + 1

    no_plan = [w for w in expected if not plan_found.get(w, False)]
    if len(no_plan) >= quorum:
        verdict = 'no_plan' if all(not hash_sets.get(w) for w in no_plan) else 'rejected'
        return verdict, [], []

    # A worker whose plan has no task at position i votes None ("the plan ends
    # here"), so a majority can also agree on a shorter plan.
    length = max(len(hash_sets.get(w, [])) for w in expected)
    tasks = []
    for i in range(length):
        votes = {}
        for w in expected:
            hs = hash_sets.get(w, [])
            votes[w] = hs[i]['hash'] if i < len(hs) else None
        majority, n = Counter(votes.values()).most_common(1)[0]
        if n < quorum:                    # no majority: nobody agrees
            majority, agree = None, []
        else:
            agree = [w for w in expected if votes[w] == majority]
        ref = next((hash_sets[w][i] for w in agree if majority is not None), None)
        tasks.append({
            'index': i,
            'task_id': ref['task_id'] if ref else f'T{i:02d}',
            'name': ref['name'] if ref else None,
            'params': ref['params'] if ref else None,
            'majority_hash': majority,
            'votes': votes,
            'agree': agree,
            'dissent': [w for w in expected if w not in agree],
            'end': n >= quorum and majority is None,   # majority: plan has ended
            'ok': n >= quorum,
        })

    # atomic decision: only now, with every task checked
    if tasks and all(t['ok'] for t in tasks):
        plan = [[t['name']] + list(t['params']) for t in tasks if not t['end']]
        return 'confirmed', tasks, plan
    return 'rejected', tasks, []


###############################################################################
# Voter service

class Voter:
    def __init__(self, client):
        self.client = client
        self.lock = threading.Lock()
        self.requests = {}       # request_id -> request record
        self.suspended = False
        self.failed = set()      # failed nodes: suspended until each one is ready
        self.generation = 0      # bumped by node failures (stops a running reveal)
        self.activity = Activity(client, 'voter')

    # --- node failure: suspend, discard, clear; resume on ready ------------------

    def node_failure(self, node):
        with self.lock:
            self.suspended = True
            self.failed.add(node)
            self.generation += 1
            discarded = [r for r in self.requests.values() if not r['decided']]
            for r in discarded:
                held = ', '.join(r['received']) or 'none'
                r.update(decided=True, state='discarded',
                         reason=f'node failure: {node}; discarded hash sets ({held})')
                self._event(r, 'discarded', r['reason'])
            self.requests = {}
            log(f'node failure of {node}: suspended, discarded {len(discarded)} '
                f'undecided request(s), state cleared; waiting for ready from {node}')
            held = (f'discarded the hash sets of {len(discarded)} request(s)' if discarded
                    else 'no hash sets held')
            self.activity('suspended', f'suspended after the node failure of {node}: {held}; '
                          f'waiting for its ready message', failed=sorted(self.failed))

    def ready(self, node):
        """system/ready from a worker: resume once every failed node is ready."""
        with self.lock:
            if node not in self.failed:
                return
            self.failed.discard(node)
            if self.failed:
                rest = ", ".join(sorted(self.failed))
                log(f'{node} ready; still waiting for {rest}')
                self.activity('suspended', f'{node} ready; still waiting for {rest}',
                              failed=sorted(self.failed))
                return
            self.suspended = False
            self.activity('idle', f'{node} ready: resumed; waiting for an input task')
        log(f'{node} ready: resuming')

    def _record(self, request_id, scenario=None, source=None):
        r = self.requests.get(request_id)
        if r is None:
            r = self.requests[request_id] = {
                'request_id': request_id, 'scenario': scenario, 'source': source,
                'state': 'waiting', 'expected': EXPECTED, 'received': [],
                'hash_sets': {}, 'plan_found': {}, 'started': time.time(),
                'deadline': time.monotonic() + (DEMO['vote_timeout'] if demo() else TIMEOUT), 'decided': False,
                'tasks': [], 'confirmed_plan': [], 'reason': None,
                'history': [],
            }
            while len(self.requests) > MAX_REQUESTS:
                self.requests.pop(next(iter(self.requests)))
            self._event(r, 'waiting', f'waiting for hash sets from {", ".join(EXPECTED)}')
        if scenario and not r['scenario']:
            r['scenario'] = scenario
        return r

    def input_task(self, task):
        with self.lock:
            if self.suspended:
                log(f'{task["request_id"]}: input task ignored (suspended)')
                return
            self._record(task['request_id'], task.get('scenario'), task.get('source'))

    def plan_result(self, result):
        with self.lock:
            if self.suspended:
                log(f'{result["request_id"]}: hash set from {result["worker_id"]} '
                    f'ignored (suspended)')
                return
            r = self._record(result['request_id'], result.get('scenario'), result.get('source'))
            w = result['worker_id']
            if r['decided']:
                log(f'{r["request_id"]}: late hash set from {w} ignored ({r["state"]})')
                return
            if w not in EXPECTED or w in r['received']:
                return
            r['received'].append(w)
            r['hash_sets'][w] = result['hashes']
            r['plan_found'][w] = result['success']
            r['state'] = 'receiving'
            self._event(r, 'received', f'hash set from {w} '
                        f'({len(result["hashes"])} tasks), {len(r["received"])}/{len(EXPECTED)}')
            if len(r['received']) == len(EXPECTED):
                self._decide(r)

    def check_timeouts(self):
        now = time.monotonic()
        with self.lock:
            if self.suspended:
                return
            for r in self.requests.values():
                if not r['decided'] and not r.get('checking') and now >= r['deadline']:
                    missing = [w for w in EXPECTED if w not in r['received']]
                    r['decided'] = True
                    r['state'] = 'incomplete'
                    r['reason'] = f'no hash set from {", ".join(missing)} within {TIMEOUT:g}s'
                    self._event(r, 'incomplete', r['reason'])

    def _decide(self, r):
        verdict, tasks, plan = match(r['hash_sets'], r['plan_found'], EXPECTED)
        if demo() and tasks:
            r['checking'] = True
            r['state'] = 'checking'
            threading.Thread(target=self._reveal, daemon=True,
                             args=(r, self.generation, verdict, tasks, plan)).start()
        else:
            self._finalize(r, verdict, tasks, plan)

    def _reveal(self, r, gen, verdict, tasks, plan):
        """Demo mode: publish the comparison task by task; the (atomic)
        verdict follows only after the last task."""
        n = len(EXPECTED)
        for k, t in enumerate(tasks, 1):
            time.sleep(DEMO['check_delay_per_task'])
            with self.lock:
                if gen != self.generation or r['decided']:
                    return                 # discarded by a node failure meanwhile
                r['tasks'] = tasks[:k]
                label = '(end of plan)' if t['end'] else t['task_id']
                self._event(r, 'checking', f'{label}: ' + (
                    f'match {len(t["agree"])}/{n}' if t['ok'] else 'NO MAJORITY'))
        with self.lock:
            if gen != self.generation or r['decided']:
                return
            r['checking'] = False
            self._finalize(r, verdict, tasks, plan)

    def _finalize(self, r, verdict, tasks, plan):
        r.update(decided=True, state=verdict, tasks=tasks, confirmed_plan=plan)
        dissent = sorted({w for t in tasks for w in t['dissent']})
        if verdict == 'confirmed':
            where = {w: ', '.join(t['task_id'] for t in tasks if w in t['dissent']) for w in dissent}
            r['reason'] = (f'all {len(tasks)} tasks matched' +
                           (f'; outvoted: {", ".join(f"{w} ({where[w]})" for w in dissent)}'
                            if dissent else ' unanimously'))
        elif verdict == 'rejected':
            bad = [t['task_id'] for t in tasks if not t['ok']]
            r['reason'] = (f'no majority for {", ".join(bad)}' if bad
                           else 'workers disagree on whether a plan exists')
        else:
            r['reason'] = 'workers agree that no plan exists'
        self._event(r, verdict, r['reason'])
        if verdict == 'confirmed':     # the only message back to the workers
            self.client.publish(TOPIC_VOTER_CONFIRMED, json.dumps({
                'request_id': r['request_id'], 'scenario': r['scenario'],
                'confirmed_plan': plan, 'ts': time.time()}), qos=1)
            log(f'{r["request_id"]}: confirmation sent to workers: execution may start')

    def _event(self, r, event, message):
        r['history'].append({'event': event, 'message': message, 'ts': time.time()})
        log(f'{r["request_id"]}: {event}: {message}')
        msg = {k: v for k, v in r.items() if k not in ('hash_sets', 'deadline')}
        msg['event'] = event
        self.client.publish(TOPIC_VOTER_EVENTS, json.dumps(msg), qos=1)
        if event != 'discarded':       # reported once by node_failure
            text = {'checking': f'comparing: {message}',
                    'confirmed': f'confirmed: {message}; workers notified',
                    'rejected': f'rejected: {message}',
                    'incomplete': f'incomplete: {message}',
                    'no_plan': message}.get(event, message)
            self.activity(event, text, request_id=r['request_id'])


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='sead-voter')
    client.will_set(TOPIC_VOTER_ONLINE, 'offline', qos=1, retain=True)
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    voter = Voter(client)
    started = threading.Event()

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log(f'connect failed: {reason_code}')
            return
        log(f'connected to {MQTT_HOST}:{MQTT_PORT}; expecting {", ".join(EXPECTED)}, '
            f'timeout {TIMEOUT:g}s')
        c.subscribe([(TOPIC_INPUT_TASK, 1), (TOPIC_PLAN_RESULT, 1), (TOPIC_NODE_FAILURE, 1),
                     (TOPIC_SYSTEM_READY, 1), (TOPIC_RESET, 1),
                     (TOPIC_CONFIG, 1)])
        c.publish(TOPIC_VOTER_ONLINE, 'online', qos=1, retain=True)
        if not started.is_set():           # first connection after the start
            started.set()
            voter.activity('idle', 'started: waiting for an input task')

    def on_message(c, userdata, msg):
        if msg.topic == TOPIC_RESET:
            threading.Thread(target=reset_exit, args=(log,), daemon=True).start()
            return
        try:
            data = json.loads(msg.payload)
            if msg.topic == TOPIC_CONFIG:
                apply_config(data)
                log(f'config: {CONFIG}')
            elif msg.topic == TOPIC_NODE_FAILURE:
                voter.node_failure(data.get('node', '?'))
            elif msg.topic == TOPIC_SYSTEM_READY:
                voter.ready(data.get('node'))
            elif msg.topic == TOPIC_INPUT_TASK:
                voter.input_task(data)
            else:
                voter.plan_result(data)
        except (ValueError, KeyError, TypeError) as e:
            log(f'invalid message on {msg.topic}: {e!r}')

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=10)
    client.loop_start()

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    while not stop.wait(0.1):
        voter.check_timeouts()

    log('shutting down')
    if client.is_connected():
        client.publish(TOPIC_VOTER_ONLINE, 'offline', qos=1, retain=True).wait_for_publish(2)
    client.disconnect()
    client.loop_stop()


if __name__ == '__main__':
    main()
