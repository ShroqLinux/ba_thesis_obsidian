"""
Test cases for the redundant planning system, run from the web UI
("Test cases" panel) with POST /api/test_case {"case": KEY} and, for test
cases that leave a fault behind, ended with {"case": KEY, "action": "end"}.

A test case
  - says what to publish to start it                 (commands)
  - and, if its fault outlives the run, to end it    (end_commands)
  - follows its progress from the MQTT traffic       (observe -> phase changes)
  - may report a progress bar for a phase            (progress)

Its log quotes what the components report about themselves
(sead/activity/<node>, see protocol.Activity): "voter: hash set from
worker-1 (6 tasks), 1/3". Only facts a component cannot know (e.g. the
content of the input state, the method a plan used) are worded by the test
case.

The web server first announces the test case on test/case (JSON {"case",
"action": "start" | "end", "worker", "request_id"}), then publishes its
commands. Every MQTT message, the announcement included, is fed to
observe(), so a test case's progress is part of the recorded message
journal and is reproduced exactly in the replay.

Add a test case by subclassing TestCase and listing an instance in
TEST_CASES at the bottom.
"""

import os

from protocol import (topic_fault, TOPIC_TEST, TOPIC_VOTER_EVENTS, TOPIC_MONITOR_RESTART,
                      TOPIC_DISPATCHER_CONTROL, DEMO, demo)

MONITOR_TIMEOUT = float(os.environ.get('MONITOR_TIMEOUT', '5.0'))
FINAL_VOTES = ('confirmed', 'rejected', 'incomplete', 'no_plan', 'discarded')


def cmd(topic, payload, retain=False, after=0.0):
    """One command of a test case: publish `payload` on `topic`, `after`
    seconds after the start."""
    return {'topic': topic, 'payload': payload, 'retain': retain, 'after': after}


class TestCase:
    key = ''
    title = ''
    description = ''
    # phase -> (label, level); level is one of ok | info | warn | fail
    phases = {'idle': ('not run', 'ok')}
    start_phase = 'started'
    busy_phases = ()            # phases in which no test case can be started
    end_phases = ()             # phases in which the "End" button is offered
    needs_idle_dispatcher = False   # has the dispatcher send an input: no run may be active

    def __init__(self, worker):
        self.worker = worker

    @property
    def workers(self):
        """The workers the test case injects faults into (all must be alive)."""
        return [self.worker]

    # --- what to publish -------------------------------------------------------

    def commands(self, request_id):
        """[cmd(...)] published to start the test case. request_id: id for
        an input task the test case has the dispatcher send."""
        return []

    def end_commands(self):
        """[cmd(...)] published by "End" (clear a fault that outlives the run)."""
        return []

    def dispatch(self, scenario, request_id, after=0.0):
        """Have the dispatcher send one input task (outside a run)."""
        return cmd(TOPIC_DISPATCHER_CONTROL, f'dispatch {scenario} {request_id}', after=after)

    # --- following the run -----------------------------------------------------

    def observe(self, topic, data, run):
        """One MQTT message (data: parsed JSON or str); run: the current run
        of this test case ({'phase', 'request_id'}; phase 'idle' if it is not
        the running one). Returns None or (new_phase, message, starts_run):
        new_phase None keeps the phase and only adds the message."""
        if topic == TOPIC_TEST and isinstance(data, dict) and data.get('case') == self.key:
            if data.get('action') == 'end':
                return (('ending', 'End: fault cleared', False)
                        if run['phase'] in self.end_phases else None)
            return self.start_phase, self.start_message(), True
        if run['phase'] == 'idle':
            return None
        return self.follow(topic, data, run)

    def start_message(self):
        return f'{self.title} started on {self.worker}'

    def follow(self, topic, data, run):
        return None

    def progress(self, phase, worker):
        """Optional progress bar for the current phase: {'label', 'pct'}.
        worker: the target worker's entry from the workers list."""
        return None

    def info(self):
        return {'key': self.key, 'title': self.title, 'description': self.description,
                'worker': self.worker, 'workers': self.workers, 'can_end': bool(self.end_commands()),
                'end_phases': list(self.end_phases),
                'needs_idle_dispatcher': self.needs_idle_dispatcher}

    # --- helpers for follow() ----------------------------------------------------

    @staticmethod
    def _report(topic, data, node=None, states=None):
        """The activity report of a component (sead/activity/<node>), if this
        message is one (from `node`, in one of `states`), else None."""
        if not topic.startswith('sead/activity/') or not isinstance(data, dict):
            return None
        if node is not None and data.get('node') != node:
            return None
        if states is not None and data.get('state') not in states:
            return None
        return data

    @staticmethod
    def _quote(report):
        """The log line for a component's report: its own words."""
        return f'{report["node"]}: {report["text"]}'

    def _suspension(self, r, phase, phases):
        """Voter and dispatcher reports on the target's failure: suspended,
        and resumed on its ready message."""
        if r['node'] not in ('voter', 'dispatcher') or phase not in phases:
            return None
        if r['state'] == 'suspended' and self.worker in r['text']:
            return None, self._quote(r), False
        if r['text'].startswith(f'{self.worker} ready'):
            return None, self._quote(r), False
        return None

    @staticmethod
    def _rid(data, run):
        return (isinstance(data, dict) and bool(run.get('request_id'))
                and data.get('request_id') == run['request_id'])

    @staticmethod
    def _heartbeat_progress(phase, worker, phases):
        age = (worker or {}).get('age_s')
        if phase not in phases or age is None:
            return None
        return {'label': f'no heartbeat for {age:.1f} s of {MONITOR_TIMEOUT:g} s (monitor timeout)',
                'pct': min(100.0, 100.0 * age / MONITOR_TIMEOUT)}


###############################################################################
# Test case 1: heartbeat failure

class HeartbeatFailure(TestCase):
    """The target worker stops sending heartbeats (and stops planning) while
    its process keeps running. Expected: the monitor's timer for it expires,
    the monitor sends it a restart signal and broadcasts a node failure, the
    system suspends, the worker exits and Docker restarts it, it sends ready
    after its start-up, and the system resumes."""

    key = 'heartbeat_failure'
    title = '1 · Heartbeat failure'
    phases = {
        'idle':       ('not run', 'ok'),
        'injected':   ('heartbeats stopped', 'warn'),
        'detected':   ('failure detected by the monitor, system suspended', 'fail'),
        'restarting': ('worker restarting', 'fail'),
        'recovered':  ('recovered', 'ok'),
    }
    start_phase = 'injected'
    busy_phases = ('injected', 'detected', 'restarting')

    @property
    def description(self):
        return (f'{self.worker} stops sending heartbeats. The monitor detects it after '
                f'{MONITOR_TIMEOUT:g} s, restarts it and suspends the system until '
                f'{self.worker} is ready again.')

    def commands(self, request_id):
        return [cmd(topic_fault(self.worker), self.key)]

    def start_message(self):
        return f'heartbeat failure injected on {self.worker} (no heartbeats, no planning)'

    def follow(self, topic, data, run):
        w, phase = self.worker, run['phase']
        r = self._report(topic, data)
        if r is None:
            return None
        node, st = r['node'], r['state']
        if node == 'monitor' and st == 'timeout' and r.get('worker') == w and phase == 'injected':
            return 'detected', self._quote(r), False
        if node == w and st == 'restarting' and phase in ('injected', 'detected'):
            return 'restarting', self._quote(r), False
        if node == w and st == 'idle' and phase in ('detected', 'restarting'):
            return None, self._quote(r), False          # started: ready sent
        if node == 'monitor' and st == 'recovered' and r.get('worker') == w:
            return 'recovered', self._quote(r), False
        return self._suspension(r, phase, self.busy_phases)

    def progress(self, phase, worker):
        return self._heartbeat_progress(phase, worker, ('injected',))


###############################################################################
# Test case 2: corrupted transmission to the voter

class CorruptedTransmission(TestCase):
    """All workers plan correctly, but on the way to the voter one local
    parameter of every worker's task set is altered beyond its tolerance,
    a different parameter for each worker. Every parameter still has two
    correct values. Expected: the voter compiles the final plan from the
    correct values (each fault is masked) and outvotes all three workers,
    although none has failed; the monitor detects nothing, no restart."""

    key = 'corrupted_transmission'
    title = '2 · Corrupted transmission to voter'
    scenario = 'emitting'
    # worker -> local parameter altered in its task set (each in a different task)
    corrupted = {'worker-1': 'heading', 'worker-2': 'radar_bearing', 'worker-3': 'fuel'}
    phases = {
        'idle':       ('not run', 'ok'),
        'armed':      ('fault armed: the next task sets are corrupted in transmission', 'warn'),
        'dispatched': ('dispatcher sent the input task: planning', 'info'),
        'corrupted':  ('task sets corrupted on their way to the voter', 'warn'),
        'masked':     ('voter compiled the final plan from the correct values: faults masked',
                       'info'),
        'completed':  ('cycle completed with the correct plan; all three workers outvoted '
                       'although none has failed', 'ok'),
        'unexpected': ('unexpected result (see log)', 'fail'),
    }
    start_phase = 'armed'
    busy_phases = ('armed', 'dispatched', 'corrupted', 'masked')
    needs_idle_dispatcher = True

    @property
    def workers(self):
        return sorted(self.corrupted)

    @property
    def description(self):
        alt = ', '.join(f'{w}: {v}' for w, v in sorted(self.corrupted.items()))
        return (f'All workers plan correctly; on the way to the voter one local parameter of '
                f'each task set is altered beyond its tolerance ({alt}). The voter masks the '
                f'faults with the 2-of-3 majority of every parameter but outvotes all three '
                f'workers; no node failure.')

    def commands(self, request_id):
        return [cmd(topic_fault(w), f'{self.key} {v}') for w, v in sorted(self.corrupted.items())] \
            + [self.dispatch(self.scenario, request_id, after=0.5)]

    def start_message(self):
        return ('the next task sets will be corrupted in transmission: '
                + ', '.join(f'{w} {v}' for w, v in sorted(self.corrupted.items())))

    def follow(self, topic, data, run):
        phase = run['phase']
        if topic == TOPIC_VOTER_EVENTS and self._rid(data, run) and data.get('state') in FINAL_VOTES:
            # every worker outvoted exactly at its altered parameter
            out = {}
            for t in data.get('tasks', []):
                for lp in t.get('locals', []):
                    for w in lp.get('dist', {}):
                        if w not in lp.get('accepted', []):
                            out.setdefault(w, []).append(lp['name'])
            got = ', '.join(f'{w} at {"/".join(v)}' for w, v in sorted(out.items())) or 'none'
            verdict = f'voter: {data["state"]}; outvoted: {got}'
            ok = data['state'] == 'confirmed' and out == {w: [v] for w, v in self.corrupted.items()}
            return ('masked' if ok else 'unexpected'), verdict, False
        r = self._report(topic, data)
        if r is None or phase not in self.busy_phases:
            return None
        node, st, mine = r['node'], r['state'], self._rid(r, run)
        if node == 'dispatcher' and st == 'sent' and mine:
            return 'dispatched', self._quote(r), False
        if node in self.corrupted and r.get('test_fault') == self.key and mine:
            return 'corrupted', self._quote(r), False
        if node == 'dispatcher' and st in ('passed', 'failed') and mine:
            return ('completed' if st == 'passed' and phase == 'masked' else 'unexpected'), \
                self._quote(r), False
        if node == 'monitor' and st == 'timeout':
            return 'unexpected', self._quote(r), False
        return None


###############################################################################
# Test case 3: unsuccessful node restart

class RestartFailure(TestCase):
    """As the heartbeat failure, but every start-up of the restarted worker
    aborts before it goes online (retained fault), so Docker restarts it
    again and again. Expected: the node never recovers and the cluster stays
    in standby, although the other two workers are operational."""

    key = 'restart_failure'
    title = '3 · Unsuccessful node restart'
    phases = {
        'idle':           ('not run', 'ok'),
        'injected':       ('heartbeats stopped; every start-up will abort', 'warn'),
        'detected':       ('failure detected by the monitor, system suspended', 'fail'),
        'restarting':     ('worker restarting', 'fail'),
        'restart_failed': ('restart unsuccessful: no ready message, cluster stays in standby',
                           'fail'),
        'ending':         ('fault cleared: waiting for the next start-up', 'warn'),
        'recovered':      ('recovered', 'ok'),
    }
    start_phase = 'injected'
    busy_phases = ('injected', 'detected', 'restarting', 'restart_failed', 'ending')
    end_phases = ('injected', 'detected', 'restarting', 'restart_failed')

    @property
    def description(self):
        return (f'{self.worker} stops sending heartbeats and is restarted by the monitor, but '
                f'its start-up aborts every time. The cluster stays in standby. "End" clears '
                f'the fault.')

    def commands(self, request_id):
        return [cmd(topic_fault(self.worker), self.key, retain=True)]

    def end_commands(self):
        return [cmd(topic_fault(self.worker), '', retain=True)]

    def start_message(self):
        return f'restart failure injected on {self.worker} (no heartbeats; start-up will abort)'

    def follow(self, topic, data, run):
        w, phase = self.worker, run['phase']
        r = self._report(topic, data)
        if r is None:
            return None
        node, st = r['node'], r['state']
        if node == 'monitor' and st == 'timeout' and r.get('worker') == w and phase == 'injected':
            return 'detected', self._quote(r), False
        if node == w and st == 'restarting' and phase in ('injected', 'detected'):
            return 'restarting', self._quote(r), False
        if node == w and st == 'start_failed' and phase in self.busy_phases:
            return ('restart_failed' if phase != 'ending' else None), self._quote(r), False
        if node == w and st == 'idle' and phase in self.busy_phases:
            return None, self._quote(r), False          # started: ready sent
        if node == 'voter' and st == 'incomplete' and phase in self.busy_phases:
            return None, self._quote(r), False
        if node == 'monitor' and st == 'recovered' and r.get('worker') == w:
            return 'recovered', self._quote(r), False
        return self._suspension(r, phase, self.busy_phases)

    def progress(self, phase, worker):
        return self._heartbeat_progress(phase, worker, ('injected',))


###############################################################################
# Test case 4: unsuccessful node initialization

class InitFailure(TestCase):
    """The target worker and the monitor are restarted; the worker's start-up
    never completes (retained fault), so it never sends a heartbeat and the
    monitor never starts a timer for it. Expected: the dispatcher's first
    input is planned by the other two workers only, the voter cannot complete
    the voting cycle, and no failure is detected."""

    key = 'init_failure'
    title = '4 · Unsuccessful node initialization'
    scenario = 'emitting'
    dispatch_after = 8.0           # s: monitor and worker have restarted by then
    phases = {
        'idle':       ('not run', 'ok'),
        'started':    ('restarting the monitor and the worker', 'warn'),
        'hanging':    ('start-up hangs before the first heartbeat: monitor has no timer for it',
                       'warn'),
        'dispatched': ('dispatcher sent the first input task', 'warn'),
        'blocked':    ('first voting cycle not completed; no failure detected', 'fail'),
        'ending':     ('fault cleared: completing the start-up', 'warn'),
        'ended':      ('start-up completed: the monitor times the worker', 'ok'),
    }
    busy_phases = ('started', 'hanging', 'dispatched', 'blocked', 'ending')
    end_phases = ('started', 'hanging', 'dispatched', 'blocked')
    needs_idle_dispatcher = True

    @property
    def description(self):
        return (f'Restarts the monitor (no timers) and {self.worker}, whose start-up never '
                f'sends a heartbeat. The dispatcher\'s first input cannot be voted on and no '
                f'failure is detected. "End" lets the start-up complete.')

    def commands(self, request_id):
        return [cmd(topic_fault(self.worker), self.key, retain=True),
                cmd(TOPIC_MONITOR_RESTART, 'restart'),
                self.dispatch(self.scenario, request_id, after=self.dispatch_after)]

    def end_commands(self):
        return [cmd(topic_fault(self.worker), '', retain=True)]

    def start_message(self):
        return (f'restarting the monitor and {self.worker}; the start-up of {self.worker} '
                f'will never complete')

    def follow(self, topic, data, run):
        w, phase = self.worker, run['phase']
        r = self._report(topic, data)
        if r is None or phase not in self.busy_phases:
            return None
        node, st, mine = r['node'], r['state'], self._rid(r, run)
        if node == 'monitor':                           # timers: whom it watches
            if phase == 'ending' and w in r.get('watching', []):
                return 'ended', self._quote(r), False
            if st == 'timeout':
                return None, 'unexpected: ' + self._quote(r), False
            return None, self._quote(r), False
        if node == w and r.get('test_fault') == self.key and st == 'starting':
            return 'hanging', self._quote(r), False
        if node == w and st in ('restarting', 'idle'):
            return None, self._quote(r), False
        if node == 'dispatcher' and st == 'sent' and mine:
            return 'dispatched', self._quote(r), False
        if node == 'voter' and mine and st in FINAL_VOTES:
            return 'blocked', self._quote(r), False
        if node == 'voter' and mine:
            return None, self._quote(r), False
        return None


###############################################################################
# Test cases 5 and 6: local parameters out of tolerance

class OutlierRounds(TestCase):
    """Base of the test cases on inexact voting: in each round, the given
    sensors of the given workers are shifted out of the voter's tolerance
    for one input task (fault "sensor_outlier VAR OFFSET", see worker.py),
    then the dispatcher sends that input task. rounds: [[(worker, sensor,
    offset), ...], ...]. The input tasks of a run have the request ids
    <request_id>-1, -2, ..."""

    scenario = 'emitting'
    rounds = []
    expected = 'confirmed'          # voter verdict expected in every round
    needs_idle_dispatcher = True

    @property
    def workers(self):
        return sorted({w for r in self.rounds for w, _, _ in r})

    def interval(self):
        """s between rounds: a round's cycle must have ended (task sets are
        sent after 3 s; demo mode paces a cycle at the dispatch interval)."""
        return DEMO['dispatch_interval'] if demo() else 8.0

    def commands(self, request_id):
        out, dt = [], self.interval()
        for i, faults in enumerate(self.rounds):
            t0 = i * dt
            out += [cmd(topic_fault(w), f'sensor_outlier {var} {off:g}', after=t0)
                    for w, var, off in faults]
            out.append(self.dispatch(self.scenario, f'{request_id}-{i + 1}', after=t0 + 0.5))
        return out

    @staticmethod
    def _round(data, run):
        """The round (1, 2, ...) a message with a request id belongs to, or None."""
        rid = (data or {}).get('request_id') if isinstance(data, dict) else None
        base = run.get('request_id')
        if not rid or not base or not rid.startswith(base + '-'):
            return None
        try:
            return int(rid[len(base) + 1:])
        except ValueError:
            return None

    def verdict_ok(self, k, data):
        """(as expected?, log text) for the voter's final verdict of round k."""
        raise NotImplementedError

    def follow(self, topic, data, run):
        phase = run['phase']
        n = len(self.rounds)
        if (topic == TOPIC_VOTER_EVENTS and isinstance(data, dict)
                and data.get('state') in FINAL_VOTES):
            k = self._round(data, run)
            if k is None:
                return None
            ok, text = self.verdict_ok(k, data)
            if not ok:
                return 'unexpected', f'round {k}: voter: {data["state"]}: {text}', False
            return (f'voted{k}' if k < n or self.expected == 'confirmed' else 'completed'), \
                f'round {k}: voter: {data["state"]}: {text}', False
        r = self._report(topic, data)
        if r is None or phase in ('idle', 'unexpected'):
            return None
        node, st, k = r['node'], r['state'], self._round(r, run)
        if node == 'monitor' and st == 'timeout':
            return 'unexpected', 'unexpected: ' + self._quote(r), False
        if k is None:
            return None
        if node in self.workers and r.get('test_fault') == 'sensor_outlier':
            return None, f'round {k}: ' + self._quote(r), False
        if node == 'dispatcher' and st in ('passed', 'failed', 'discarded'):
            done = k == n and phase == f'voted{n}' and st == 'passed'
            return ('completed' if done else None), f'round {k}: ' + self._quote(r), False
        return None


class ChangingOutlier(OutlierRounds):
    """In every round one worker's sensor reading is out of tolerance, but
    not always the same worker's. Expected: each time the voter confirms
    the plan with the other two values and outvotes the deviating worker;
    the final plan is published every round; no node failure (the worker
    is responsive, its planning is correct)."""

    key = 'changing_outlier'
    title = '5 · Changing outlier'
    rounds = [[('worker-1', 'heading', 8)],
              [('worker-3', 'position', 60)],
              [('worker-1', 'airspeed', 12)],
              [('worker-2', 'radar_bearing', 10)]]

    @property
    def phases(self):
        n = len(self.rounds)
        ph = {'idle': ('not run', 'ok'),
              'started': (f'round 1 of {n}: one worker\'s sensor out of tolerance', 'warn')}
        for k, faults in enumerate(self.rounds, 1):
            w, var, _ = faults[0]
            ph[f'voted{k}'] = (f'round {k} of {n}: {w} outvoted on {var}, plan confirmed'
                               + ('' if k == n else '; next round'), 'info')
        ph['completed'] = (f'all {n} rounds masked: a different worker outvoted each time, '
                           f'no node failure', 'ok')
        ph['unexpected'] = ('unexpected result (see log)', 'fail')
        return ph

    @property
    def busy_phases(self):
        return ('started',) + tuple(f'voted{k}' for k in range(1, len(self.rounds) + 1))

    @property
    def description(self):
        steps = '; '.join(f'{k}: {w} {var} {off:+g}' for k, r in enumerate(self.rounds, 1)
                          for w, var, off in r)
        return (f'{len(self.rounds)} input tasks; for each, one worker\'s sensor is out of '
                f'tolerance, not always the same worker ({steps}). The voter masks each '
                f'deviation and outvotes that worker; no node failure.')

    def start_message(self):
        return f'{len(self.rounds)} rounds, one sensor out of tolerance each'

    def verdict_ok(self, k, data):
        w, var, _ = self.rounds[k - 1][0]
        dissent = sorted({x for t in data.get('tasks', []) for x in t.get('dissent', [])})
        ok = data['state'] == 'confirmed' and dissent == [w]
        return ok, (f'outvoted: {", ".join(dissent) or "none"}'
                    + ('' if ok else f' (expected {w})'))


class NoAgreement(OutlierRounds):
    """All three workers read the same sensor with values that differ by more
    than the tolerance from each other: no value has a 2-of-3 majority within
    eps. Expected: the voter rejects the plan, no final plan is sent, nothing
    is published to the actuators; no node failure is detected (a
    disagreement does not show which node is faulty)."""

    key = 'no_agreement'
    title = '6 · No agreement on a local parameter'
    expected = 'rejected'
    rounds = [[('worker-1', 'heading', -6), ('worker-3', 'heading', 6)]]
    phases = {
        'idle':       ('not run', 'ok'),
        'started':    ('three different heading readings, pairwise out of tolerance', 'warn'),
        'completed':  ('voter rejected the plan: nothing published, no node failure', 'ok'),
        'unexpected': ('unexpected result (see log)', 'fail'),
    }
    busy_phases = ('started',)

    @property
    def workers(self):
        return ['worker-1', 'worker-2', 'worker-3']   # worker-2's reading is the third value

    description = ('worker-1 reads the heading 6° low, worker-3 6° high, worker-2 correctly: '
                   'three values, pairwise more than ε = 2.1° apart. No value has a 2-of-3 '
                   'majority: the voter rejects the plan and nothing is published.')

    def start_message(self):
        return 'heading: worker-1 -6°, worker-2 unchanged, worker-3 +6°'

    def verdict_ok(self, k, data):
        return data['state'] == 'rejected', data.get('reason') or ''

TEST_WORKER = os.environ.get('TEST_WORKER', 'worker-2')

TEST_CASES = {tc.key: tc for tc in [
    HeartbeatFailure(TEST_WORKER),
    CorruptedTransmission(TEST_WORKER),
    RestartFailure(TEST_WORKER),
    InitFailure(TEST_WORKER),
    ChangingOutlier(TEST_WORKER),
    NoAgreement(TEST_WORKER),
]}
