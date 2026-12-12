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

from protocol import (topic_fault, TOPIC_TEST, TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT,
                      TOPIC_VOTER_EVENTS, TOPIC_MONITOR_RESTART, TOPIC_DISPATCHER_CONTROL)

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
                'worker': self.worker, 'can_end': bool(self.end_commands()),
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
    """All workers plan correctly, but one hash of the target worker's hash
    set is altered on its way to the voter. Expected: the voter confirms the
    majority plan of the other two (the fault is masked) and attributes the
    deviation to the target worker, although its planning was correct; the
    monitor detects nothing, no restart."""

    key = 'corrupted_transmission'
    title = '2 · Corrupted transmission to voter'
    scenario = 'emitting'
    phases = {
        'idle':       ('not run', 'ok'),
        'armed':      ('fault armed: the next hash set is corrupted in transmission', 'warn'),
        'dispatched': ('dispatcher sent the input task: planning', 'info'),
        'corrupted':  ('hash set corrupted on its way to the voter', 'warn'),
        'masked':     ('voter confirmed the majority plan: fault masked', 'info'),
        'completed':  ('cycle completed with the correct plan; deviation recorded '
                       'against a node that has not failed', 'ok'),
        'unexpected': ('unexpected result (see log)', 'fail'),
    }
    start_phase = 'armed'
    busy_phases = ('armed', 'dispatched', 'corrupted', 'masked')
    needs_idle_dispatcher = True

    @property
    def description(self):
        return (f'All workers plan correctly; one hash of {self.worker}\'s hash set is altered '
                f'on its way to the voter. The voter masks it with the 2-of-3 majority but '
                f'attributes the deviation to {self.worker}; no node failure.')

    def commands(self, request_id):
        return [cmd(topic_fault(self.worker), self.key),
                self.dispatch(self.scenario, request_id, after=0.5)]

    def start_message(self):
        return f'{self.worker}: the next hash set will be corrupted in transmission'

    def follow(self, topic, data, run):
        w, phase = self.worker, run['phase']
        if topic == TOPIC_VOTER_EVENTS and self._rid(data, run) and data.get('state') in FINAL_VOTES:
            dissent = [t['task_id'] for t in data.get('tasks', []) if w in t.get('dissent', [])]
            verdict = f'voter: {data["state"]}: {data.get("reason")}'
            if data['state'] == 'confirmed' and dissent:
                return 'masked', verdict, False
            return 'unexpected', verdict, False
        r = self._report(topic, data)
        if r is None or phase not in self.busy_phases:
            return None
        node, st, mine = r['node'], r['state'], self._rid(r, run)
        if node == 'dispatcher' and st == 'sent' and mine:
            return 'dispatched', self._quote(r), False
        if node == w and r.get('test_fault') == self.key and mine:
            return 'corrupted', self._quote(r), False
        if node == 'voter' and st == 'received' and mine:
            return None, self._quote(r), False
        if node == 'dispatcher' and st in ('passed', 'failed') and mine:
            return ('completed' if st == 'passed' and phase == 'masked' else 'unexpected'), \
                self._quote(r), False
        if node == 'monitor' and st == 'timeout':
            return 'unexpected', self._quote(r), False
        return None


###############################################################################
# Test case 3: contradictory initial state

class ContradictoryState(TestCase):
    """Faulty sensors: the initial state reports the radar as emitting and as
    silent. Without a check of the initial state the dispatcher distributes
    it; all workers plan the same (first applicable method m1), the voter
    confirms: a common-mode failure through the shared input."""

    key = 'contradictory_state'
    title = '3 · Contradictory initial state'
    scenario = 'contradictory'
    phases = {
        'idle':       ('not run', 'ok'),
        'started':    ('dispatcher sends a contradictory initial state', 'warn'),
        'planning':   ('workers plan from the contradictory state', 'warn'),
        'confirmed':  ('voter confirmed: identical plans from all workers', 'warn'),
        'undetected': ('fault passed the TMR cluster undetected (common-mode failure)', 'fail'),
        'unexpected': ('unexpected result (see log)', 'fail'),
    }
    busy_phases = ('started', 'planning', 'confirmed')
    needs_idle_dispatcher = True

    description = ('The dispatcher sends an initial state with radar1 both emitting and '
                   'silent (faulty sensors). All workers plan m1, the voter confirms: the '
                   'fault passes undetected (common-mode failure).')

    def commands(self, request_id):
        return [self.dispatch(self.scenario, request_id)]

    def start_message(self):
        return 'dispatcher sends scenario "contradictory" (radar_emitting and radar_silent)'

    def follow(self, topic, data, run):
        if topic == TOPIC_INPUT_TASK and self._rid(data, run):
            facts = [f'{v}[{k}]' for v, d in data['state'].items()
                     if v in ('radar_emitting', 'radar_silent') for k, x in d.items() if x]
            return 'planning', f'input state: {" and ".join(facts)} hold at the same time', False
        if topic == TOPIC_PLAN_RESULT and self._rid(data, run):
            method = ('m2 (decoy search)' if any(t[0] == 'act_as_decoy' for t in data['plan'])
                      else 'm1 (passive search)')
            return (None, f'{data["worker_id"]}: {len(data["plan"])} tasks, '
                          f'find_radar via {method}', False)
        if topic == TOPIC_VOTER_EVENTS and self._rid(data, run) and data.get('state') in FINAL_VOTES:
            return ('confirmed' if data['state'] == 'confirmed' else 'unexpected',
                    f'voter: {data["state"]}: {data.get("reason")}', False)
        r = self._report(topic, data, 'dispatcher', ('passed', 'failed'))
        if r and self._rid(r, run) and run['phase'] in self.busy_phases:
            return ('undetected' if r['state'] == 'passed' else 'unexpected'), self._quote(r), False
        return None


###############################################################################
# Test case 4: unsuccessful node restart

class RestartFailure(TestCase):
    """As the heartbeat failure, but every start-up of the restarted worker
    aborts before it goes online (retained fault), so Docker restarts it
    again and again. Expected: the node never recovers and the cluster stays
    in standby, although the other two workers are operational."""

    key = 'restart_failure'
    title = '4 · Unsuccessful node restart'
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
# Test case 5: unsuccessful node initialization

class InitFailure(TestCase):
    """The target worker and the monitor are restarted; the worker's start-up
    never completes (retained fault), so it never sends a heartbeat and the
    monitor never starts a timer for it. Expected: the dispatcher's first
    input is planned by the other two workers only, the voter cannot complete
    the voting cycle, and no failure is detected."""

    key = 'init_failure'
    title = '5 · Unsuccessful node initialization'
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
# Test case 6: common-mode failure in the task plan, caught by the rule check

class CommonModePlan(TestCase):
    """Faulty mission: the high-level task is given twice. Every worker
    decomposes it into the same plan of two sorties back to back, so the
    voter confirms it unanimously (a common-mode failure the 2-of-3 vote
    cannot see). The dispatcher's rule check rejects the plan at
    return_to_base -> fly_to_area: nothing is executed."""

    key = 'common_mode_plan'
    title = '6 · Common-mode failure in the task plan'
    scenario = 'duplicated_mission'
    phases = {
        'idle':       ('not run', 'ok'),
        'started':    ('dispatcher sends a mission with a duplicated task', 'warn'),
        'planning':   ('workers plan the duplicated mission', 'warn'),
        'confirmed':  ('voter confirmed: identical plans from all workers', 'warn'),
        'rejected':   ('rule check rejected the plan: nothing executed', 'ok'),
        'unexpected': ('unexpected result (see log)', 'fail'),
    }
    busy_phases = ('started', 'planning', 'confirmed')
    needs_idle_dispatcher = True

    description = ('The dispatcher sends a mission with suppress_enemy_radar(uav1, radar1) '
                   'twice. All workers plan the same two sorties, the voter confirms; the '
                   'rule check rejects return_to_base -> fly_to_area, nothing is executed.')

    def commands(self, request_id):
        return [self.dispatch(self.scenario, request_id)]

    def start_message(self):
        return 'dispatcher sends scenario "duplicated_mission" (the same task twice)'

    def follow(self, topic, data, run):
        if topic == TOPIC_INPUT_TASK and self._rid(data, run):
            tasks = ', '.join(f'{t[0]}({", ".join(t[1:])})' for t in data['mission'])
            return 'planning', f'mission: {tasks}', False
        if topic == TOPIC_PLAN_RESULT and self._rid(data, run):
            names = [t[0] for t in data['plan']]
            joins = [f'T{i:02d}→T{i + 1:02d}' for i in range(len(names) - 1)
                     if names[i] == 'return_to_base']
            return (None, f'{data["worker_id"]}: {len(names)} tasks, '
                          f'{names.count("fly_to_area")} sorties'
                          + (f' (return_to_base → fly_to_area at {", ".join(joins)})'
                             if joins else ''), False)
        if topic == TOPIC_VOTER_EVENTS and self._rid(data, run) and data.get('state') in FINAL_VOTES:
            return ('confirmed' if data['state'] == 'confirmed' else 'unexpected',
                    f'voter: {data["state"]}: {data.get("reason")}', False)
        r = self._report(topic, data, 'dispatcher', ('passed', 'failed'))
        if r and self._rid(r, run) and run['phase'] in self.busy_phases:
            return ('rejected' if r['state'] == 'failed' else 'unexpected'), self._quote(r), False
        return None


TEST_WORKER = os.environ.get('TEST_WORKER', 'worker-2')

TEST_CASES = {tc.key: tc for tc in [
    HeartbeatFailure(TEST_WORKER),
    CorruptedTransmission(TEST_WORKER),
    ContradictoryState(TEST_WORKER),
    RestartFailure(TEST_WORKER),
    InitFailure(TEST_WORKER),
    CommonModePlan(TEST_WORKER),
]}
