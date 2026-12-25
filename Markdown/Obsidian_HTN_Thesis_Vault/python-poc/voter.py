"""
Atomic voter (thesis: subsection Voter).

For every request the voter
  1. waits until it has received the task sets (plan_result) of ALL expected
     workers -- sync2. There is no timeout: a worker that stops responding is
     detected by the monitor, whose node failure makes the voter discard the
     request,
  2. compares the task sets task by task (position i of every set holds
     plan step i, see params.task_set):
       - the task name and every global parameter must match exactly: a
         majority of workers (2 of 3) must deliver the same,
       - every local parameter is compared by inexact voting among the
         workers of that majority: the reference x_med is the value closest
         to the others (median of three scalars, for a position the one
         closest to the other two, see params.reference); a value x_i is
         accepted if d(x_i, x_med) <= eps, with d and eps of that parameter
         (params.LOCAL); a majority (2 of 3) must be accepted,
  3. and only after the ENTIRE plan has been checked decides atomically:
     if every task was verified, it compiles the final task plan (agreed
     task names and global parameters, x_med for every local parameter)
     and sends it to the dispatcher (voter/final_plan); otherwise the plan
     is rejected and nothing is sent. Outvoted workers are reported per task
     and parameter for diagnosis.

Node failure (system/node_failure from the monitor): the voter suspends,
discards every task set it holds for undecided requests and clears its
state. It then waits (standby) until the failed worker has restarted and
sent system/ready, and resumes only then.

Demo mode (system/config): the comparison is revealed task by task
("checking", 1.5 s per task) and the verdict is still published only after
the last task.

Topics:
    in   input_task      start waiting for a request
    in   plan_result     task sets from the workers
    in   system/node_failure   suspend, discard task sets, clear state
    in   system/reset    full reset: exit (Docker restarts it)
    in   system/ready    from a restarted worker: resume once every failed node is ready
    out  voter/events    JSON, QoS 1: the request's voter state after every
                         change (waiting -> receiving -> confirmed | rejected
                         | no_plan, or discarded on a node failure)
    out  voter/final_plan  JSON, QoS 1: sent ONLY when every task was
                         verified -- {request_id, scenario, source, plan}:
                         the final task plan, to the dispatcher
    out  voter/online    "online" / "offline", retained (offline = last will)
    out  sead/activity/voter  JSON, retained: what the voter is doing (see
                         protocol.Activity), published on every change

Environment:
    MQTT_HOST         broker host                        (default: localhost)
    MQTT_PORT         broker port                        (default: 1883)
    EXPECTED_WORKERS  comma-separated worker ids  (default: worker-1,worker-2,worker-3)
"""

import json
import os
import signal
import threading
import time
from collections import Counter

import paho.mqtt.client as mqtt

from params import LOCAL, distance, reference, fmt
from protocol import (TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT, TOPIC_VOTER_EVENTS,
                      TOPIC_VOTER_ONLINE, TOPIC_FINAL_PLAN, TOPIC_NODE_FAILURE,
                      TOPIC_SYSTEM_READY,
                      TOPIC_CONFIG, CONFIG, DEMO, apply_config, demo, TOPIC_RESET, reset_exit,
                      Activity)

MQTT_HOST = os.environ.get('MQTT_HOST', 'localhost')
MQTT_PORT = int(os.environ.get('MQTT_PORT', '1883'))
EXPECTED = [w.strip() for w in
            os.environ.get('EXPECTED_WORKERS', 'worker-1,worker-2,worker-3').split(',')
            if w.strip()]
MAX_REQUESTS = 200


def log(msg):
    print(f'[voter] {msg}', flush=True)


###############################################################################
# Voting (pure functions, no MQTT)

def task_key(task):
    """The part of a task that must match exactly: its name, the names and
    scopes of its parameters and the values of its global parameters."""
    if task is None:
        return None                       # the worker's plan has ended before this position
    return json.dumps([task['name']] + [
        [p['name'], p['scope']] + ([p['value']] if p['scope'] == 'global' else [])
        for p in task['params']], separators=(',', ':'))


def label(task):
    """A task as one line, e.g. fly_to_area(uav1, area_a, ~(1203.1, 852.4) m, ...)."""
    if task is None:
        return '(plan ended)'
    return f'{task["name"]}(' + ', '.join(
        ('~' if p['scope'] == 'local' else '') + fmt(p['name'], p['value'])
        for p in task['params']) + ')'


def vote(task_sets, plan_found, expected):
    """Compare the task sets of all workers task by task.

    task_sets   {worker_id: [{'task_id', 'name', 'params'}, ...]}
    plan_found  {worker_id: bool}   whether the worker found a plan
    expected    list of worker ids (quorum = majority of them)

    Returns (verdict, tasks, final_plan):
      verdict     'confirmed' | 'rejected' | 'no_plan'
      tasks       per position: the votes, the local parameters with x_med,
                  distances and accepted workers, agree/dissent, ok
      final_plan  the compiled final task plan if confirmed, else []
    The verdict is only decided after every position has been checked."""
    quorum = len(expected) // 2 + 1

    no_plan = [w for w in expected if not plan_found.get(w, False)]
    if len(no_plan) >= quorum:
        verdict = 'no_plan' if all(not task_sets.get(w) for w in no_plan) else 'rejected'
        return verdict, [], []

    length = max(len(task_sets.get(w, [])) for w in expected)
    tasks = []
    for i in range(length):
        entry = {w: (task_sets.get(w, [])[i] if i < len(task_sets.get(w, [])) else None)
                 for w in expected}
        keys = {w: task_key(entry[w]) for w in expected}
        majority, n = Counter(keys.values()).most_common(1)[0]
        rec = {'index': i, 'task_id': f'T{i:02d}', 'name': None, 'globals': [], 'locals': [],
               'votes': {w: label(entry[w]) for w in expected}, 'end': False, 'final': None}
        if n < quorum:                                   # no majority for the task itself
            rec.update(same=[], agree=[], dissent=list(expected), ok=False)
            tasks.append(rec)
            continue
        same = [w for w in expected if keys[w] == majority]   # exact match: name + globals
        rec['same'] = same
        if majority is None:                             # a majority: the plan has ended
            rec.update(end=True, agree=same, dissent=[w for w in expected if w not in same],
                       ok=True)
            tasks.append(rec)
            continue

        ref_task = entry[same[0]]
        agree, ok, final_args = set(same), True, []
        for j, p in enumerate(ref_task['params']):
            if p['scope'] == 'global':
                rec['globals'].append({'name': p['name'], 'value': p['value']})
                final_args.append(p['value'])
                continue
            values = {w: entry[w]['params'][j]['value'] for w in same}
            ref_worker, x_med = reference(p['name'], values)
            dist = {w: round(distance(p['name'], v, x_med), 2) for w, v in values.items()}
            eps = LOCAL[p['name']]['eps']
            accepted = [w for w in same if dist[w] <= eps]
            p_ok = len(accepted) >= quorum
            rec['locals'].append({'name': p['name'], 'unit': LOCAL[p['name']]['unit'],
                                  'eps': eps, 'values': values, 'x_med': x_med,
                                  'ref_worker': ref_worker, 'dist': dist,
                                  'accepted': accepted, 'ok': p_ok})
            agree &= set(accepted)
            ok = ok and p_ok
            final_args.append(x_med)
        rec.update(name=ref_task['name'], agree=[w for w in expected if w in agree],
                   dissent=[w for w in expected if w not in agree], ok=ok,
                   final=[ref_task['name']] + final_args)
        tasks.append(rec)

    # atomic decision: only now, with every task checked
    if tasks and all(t['ok'] for t in tasks):
        return 'confirmed', tasks, [t['final'] for t in tasks if not t['end']]
    return 'rejected', tasks, []


def outvoted(tasks, worker):
    """Where `worker` was outvoted, e.g. ['T00 position: 36.8 m > 13 m', 'T02']."""
    out = []
    for t in tasks:
        if worker not in t['dissent']:
            continue
        u = lambda lp: lp['unit'] if lp['unit'] == '°' else ' ' + lp['unit']   # 9.1°, 36.8 m
        bad = [f'{t["task_id"]} {lp["name"]}: {lp["dist"][worker]:g}{u(lp)} > '
               f'{lp["eps"]:g}{u(lp)}' for lp in t['locals']
               if worker in lp['dist'] and worker not in lp['accepted']]
        out += bad or [f'{t["task_id"]} task']
    return out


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
                         reason=f'node failure: {node}; discarded task sets ({held})')
                self._event(r, 'discarded', r['reason'])
            self.requests = {}
            log(f'node failure of {node}: suspended, discarded {len(discarded)} '
                f'undecided request(s), state cleared; waiting for ready from {node}')
            held = (f'discarded the task sets of {len(discarded)} request(s)' if discarded
                    else 'no task sets held')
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
                'task_sets': {}, 'plan_found': {}, 'started': time.time(),
                'decided': False, 'tasks': [], 'final_plan': [], 'reason': None,
                'history': [],
            }
            while len(self.requests) > MAX_REQUESTS:
                self.requests.pop(next(iter(self.requests)))
            self._event(r, 'waiting', f'waiting for task sets from {", ".join(EXPECTED)}')
        if scenario and not r['scenario']:
            r['scenario'] = scenario
        if source and not r['source']:
            r['source'] = source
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
                log(f'{result["request_id"]}: task set from {result["worker_id"]} '
                    f'ignored (suspended)')
                return
            r = self._record(result['request_id'], result.get('scenario'), result.get('source'))
            w = result['worker_id']
            if r['decided']:
                log(f'{r["request_id"]}: late task set from {w} ignored ({r["state"]})')
                return
            if w not in EXPECTED or w in r['received']:
                return
            r['received'].append(w)
            r['task_sets'][w] = result['tasks']
            r['plan_found'][w] = result['success']
            r['state'] = 'receiving'
            self._event(r, 'received', f'task set from {w} '
                        f'({len(result["tasks"])} tasks), {len(r["received"])}/{len(EXPECTED)}')
            if len(r['received']) == len(EXPECTED):       # sync2: all task sets available
                self._decide(r)

    def _decide(self, r):
        verdict, tasks, plan = vote(r['task_sets'], r['plan_found'], EXPECTED)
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
                lbl = '(end of plan)' if t['end'] else f'{t["task_id"]} {t["name"] or ""}'.rstrip()
                self._event(r, 'checking', f'{lbl}: ' + (
                    f'verified, {len(t["agree"])}/{n} agree' if t['ok'] else 'NOT VERIFIED'))
        with self.lock:
            if gen != self.generation or r['decided']:
                return
            r['checking'] = False
            self._finalize(r, verdict, tasks, plan)

    def _finalize(self, r, verdict, tasks, plan):
        r.update(decided=True, state=verdict, tasks=tasks, final_plan=plan)
        dissent = [w for w in EXPECTED if any(w in t['dissent'] for t in tasks)]
        if verdict == 'confirmed':
            r['reason'] = (f'all {len(tasks)} tasks verified' +
                           (f'; outvoted: ' + '; '.join(
                               f'{w} ({", ".join(outvoted(tasks, w))})' for w in dissent)
                            if dissent else ' unanimously'))
        elif verdict == 'rejected':
            bad = []
            for t in tasks:
                if t['ok']:
                    continue
                lps = [lp['name'] for lp in t['locals'] if not lp['ok']]
                bad.append(f'{t["task_id"]}' + (f' ({", ".join(lps)})' if lps else ''))
            r['reason'] = (f'no majority for {", ".join(bad)}' if bad
                           else 'workers disagree on whether a plan exists')
        else:
            r['reason'] = 'workers agree that no plan exists'
        self._event(r, verdict, r['reason'])
        if verdict == 'confirmed':     # the final plan, to the dispatcher only
            self.client.publish(TOPIC_FINAL_PLAN, json.dumps({
                'request_id': r['request_id'], 'scenario': r['scenario'],
                'source': r['source'], 'plan': plan, 'ts': time.time()}), qos=1)
            log(f'{r["request_id"]}: final task plan ({len(plan)} tasks) sent to the dispatcher')

    def _event(self, r, event, message):
        r['history'].append({'event': event, 'message': message, 'ts': time.time()})
        log(f'{r["request_id"]}: {event}: {message}')
        msg = {k: v for k, v in r.items() if k != 'task_sets'}
        msg['event'] = event
        self.client.publish(TOPIC_VOTER_EVENTS, json.dumps(msg), qos=1)
        if event != 'discarded':       # reported once by node_failure
            text = {'checking': f'comparing: {message}',
                    'confirmed': f'verified: {message}; final plan sent to the dispatcher',
                    'rejected': f'rejected: {message}',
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
        log(f'connected to {MQTT_HOST}:{MQTT_PORT}; expecting {", ".join(EXPECTED)}')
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
    stop.wait()

    log('shutting down')
    if client.is_connected():
        client.publish(TOPIC_VOTER_ONLINE, 'offline', qos=1, retain=True).wait_for_publish(2)
    client.disconnect()
    client.loop_stop()


if __name__ == '__main__':
    main()
