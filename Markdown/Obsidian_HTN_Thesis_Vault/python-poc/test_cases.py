"""
Test cases for the redundant planning system, run from the web UI
("Test cases" panel) with POST /api/test_case {"case": KEY} and, for test
cases that leave a fault behind, ended with {"case": KEY, "action": "end"}.

A test case
  - says what to publish to start it                 (commands)
  - and, if its fault outlives the run, to end it    (end_commands)
  - follows its progress from the MQTT traffic       (observe -> phase changes)
  - may report a progress bar for a phase            (progress)

The web server first announces the test case on test/case (JSON {"case",
"action": "start" | "end", "worker", "request_id"}), then publishes its
commands. Every MQTT message, the announcement included, is fed to
observe(), so a test case's progress is part of the recorded message
journal and is reproduced exactly in the replay.

Add a test case by subclassing TestCase and listing an instance in
TEST_CASES at the bottom.
"""

import os

from protocol import (topic_fault, TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY,
                      TOPIC_TEST, TOPIC_INPUT_TASK, TOPIC_PLAN_RESULT, TOPIC_VOTER_EVENTS,
                      TOPIC_RULE_CHECK, TOPIC_MONITOR_RESTART, TOPIC_MONITOR_STATUS,
                      TOPIC_DISPATCHER_CONTROL)

MONITOR_TIMEOUT = float(os.environ.get('MONITOR_TIMEOUT', '5.0'))
TOPIC_RECOVERED = 'sead/monitor/worker_recovered'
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
    node_status = ('', 'fail')  # status line + level of the target node in the system diagram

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

    def _is(self, topic, kind):
        return topic == f'sead/workers/{self.worker}/{kind}'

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
        'detected':   ('failure detected: restart signal sent, system suspended', 'fail'),
        'restarting': ('restarting (container)', 'fail'),
        'recovered':  ('recovered', 'ok'),
    }
    start_phase = 'injected'
    busy_phases = ('injected', 'detected', 'restarting')
    node_status = ('heartbeat failure (test case): no heartbeats, no planning', 'fail')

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
        if topic == TOPIC_NODE_FAILURE and isinstance(data, dict) and data.get('node') == w \
                and phase == 'injected':
            return ('detected', f'monitor: no heartbeat for {MONITOR_TIMEOUT:g} s -> '
                                f'restart signal + node failure broadcast', False)
        if self._is(topic, 'status') and data == 'offline' and phase in ('injected', 'detected'):
            return 'restarting', f'{w} exited; Docker restarts the container', False
        if topic == TOPIC_SYSTEM_READY and isinstance(data, dict) and data.get('node') == w \
                and phase in ('detected', 'restarting'):
            return None, f'{w} restarted: ready sent, components resume', False
        if topic == TOPIC_RECOVERED and isinstance(data, dict) and data.get('worker_id') == w:
            return 'recovered', f'monitor: {w} recovered, timer restarted', False
        return None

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
    node_status = ('corrupted transmission (test case): next hash set altered on its way', 'warn')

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
        if topic == TOPIC_INPUT_TASK and self._rid(data, run):
            return 'dispatched', f'dispatcher → workers: input task {data["scenario"]}', False
        if self._is(topic, 'test') and isinstance(data, dict) and data.get('event') == 'corrupted':
            return 'corrupted', f'{w}: {data["message"]}', False
        if topic == TOPIC_PLAN_RESULT and self._rid(data, run):
            return None, f'voter received the hash set of {data["worker_id"]}', False
        if topic == TOPIC_VOTER_EVENTS and self._rid(data, run) and data.get('state') in FINAL_VOTES:
            dissent = [t['task_id'] for t in data.get('tasks', []) if w in t.get('dissent', [])]
            if data['state'] == 'confirmed' and dissent:
                agree = sorted({a for t in data['tasks'] if w in t['dissent'] for a in t['agree']})
                return ('masked', f'voter: confirmed the plan of {", ".join(agree)}; deviation '
                                  f'at {", ".join(dissent)} attributed to {w}', False)
            return 'unexpected', f'voter: {data["state"]}: {data.get("reason")}', False
        if topic == TOPIC_RULE_CHECK and self._rid(data, run) \
                and data.get('event') in ('passed', 'failed'):
            if data['state'] == 'passed' and phase == 'masked':
                return ('completed', f'rule check passed: the correct plan is executed; '
                                     f'monitor: no failure, no restart of {w}', False)
            return 'unexpected', f'rule check {data["state"]}', False
        if topic == TOPIC_NODE_FAILURE and isinstance(data, dict):
            return 'unexpected', f'monitor: node failure of {data.get("node")}', False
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
            if data['state'] == 'confirmed':
                return 'confirmed', f'voter: confirmed ({data.get("reason")})', False
            return 'unexpected', f'voter: {data["state"]}: {data.get("reason")}', False
        if topic == TOPIC_RULE_CHECK and self._rid(data, run) \
                and data.get('event') in ('passed', 'failed'):
            if data['state'] == 'passed':
                return ('undetected', 'rule check passed: the plan for the contradictory '
                                      'state is executed', False)
            return 'unexpected', 'rule check failed', False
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
        'detected':       ('failure detected: restart signal sent, system suspended', 'fail'),
        'restarting':     ('restarting (container)', 'fail'),
        'restart_failed': ('restart unsuccessful: no ready message, cluster stays in standby',
                           'fail'),
        'ending':         ('fault cleared: waiting for the next start-up', 'warn'),
        'recovered':      ('recovered', 'ok'),
    }
    start_phase = 'injected'
    busy_phases = ('injected', 'detected', 'restarting', 'restart_failed', 'ending')
    end_phases = ('injected', 'detected', 'restarting', 'restart_failed')
    node_status = ('restart failure (test case): start-up aborts', 'fail')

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
        if topic == TOPIC_NODE_FAILURE and isinstance(data, dict) and data.get('node') == w \
                and phase == 'injected':
            return ('detected', f'monitor: no heartbeat for {MONITOR_TIMEOUT:g} s -> '
                                f'restart signal + node failure broadcast', False)
        if self._is(topic, 'status') and data == 'offline' and phase in ('injected', 'detected'):
            return 'restarting', f'{w} exited; Docker restarts the container', False
        if self._is(topic, 'test') and isinstance(data, dict) \
                and data.get('event') == 'startup_aborted':
            return ('restart_failed' if phase != 'ending' else None), f'{w}: {data["message"]}', False
        if topic == TOPIC_SYSTEM_READY and isinstance(data, dict) and data.get('node') == w:
            return None, f'{w} restarted: ready sent, components resume', False
        if topic == TOPIC_VOTER_EVENTS and isinstance(data, dict) \
                and data.get('state') == 'incomplete':
            return None, f'voter: incomplete: {data.get("reason")}', False
        if topic == TOPIC_RECOVERED and isinstance(data, dict) and data.get('worker_id') == w:
            return 'recovered', f'monitor: {w} recovered, timer restarted', False
        return None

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
        'ended':      ('start-up completed: first heartbeat sent', 'ok'),
    }
    busy_phases = ('started', 'hanging', 'dispatched', 'blocked', 'ending')
    end_phases = ('started', 'hanging', 'dispatched', 'blocked')
    needs_idle_dispatcher = True
    node_status = ('init failure (test case): start-up never completes', 'fail')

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
        if topic == TOPIC_MONITOR_STATUS and data == 'online':
            return (None, 'monitor restarted: no timers; a timer starts with a worker\'s '
                          'first heartbeat', False)
        if self._is(topic, 'test') and isinstance(data, dict):
            if data.get('event') == 'startup_hung':
                return 'hanging', f'{w}: {data["message"]}', False
            if data.get('event') == 'startup_completed':
                return None, f'{w}: {data["message"]}', False
        if topic == TOPIC_INPUT_TASK and self._rid(data, run):
            return 'dispatched', f'dispatcher → workers: first input task {data["scenario"]}', False
        if topic == TOPIC_PLAN_RESULT and self._rid(data, run):
            return None, f'voter received the hash set of {data["worker_id"]}', False
        if topic == TOPIC_VOTER_EVENTS and self._rid(data, run) and data.get('state') in FINAL_VOTES:
            return 'blocked', f'voter: {data["state"]}: {data.get("reason")}', False
        if topic == TOPIC_NODE_FAILURE and isinstance(data, dict):
            return None, f'unexpected: monitor declared a node failure of {data.get("node")}', False
        if self._is(topic, 'heartbeat') and phase == 'ending':
            return 'ended', f'{w}: first heartbeat; the monitor starts its timer', False
        return None


TEST_WORKER = os.environ.get('TEST_WORKER', 'worker-2')

TEST_CASES = {tc.key: tc for tc in [
    HeartbeatFailure(TEST_WORKER),
    CorruptedTransmission(TEST_WORKER),
    ContradictoryState(TEST_WORKER),
    RestartFailure(TEST_WORKER),
    InitFailure(TEST_WORKER),
]}
