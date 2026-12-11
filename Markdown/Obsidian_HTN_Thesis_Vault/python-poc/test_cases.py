"""
Test cases for the redundant planning system, run from the web UI
("Test cases" panel) with POST /api/test_case {"case": KEY}.

A test case
  - says what to publish to start it            (commands)
  - follows its progress from the MQTT traffic  (observe -> phase changes)
  - may report a progress bar for a phase       (progress)

The web server feeds every MQTT message to observe(), including the test
case's own start command, so a test case's progress is part of the recorded
message journal and is reproduced exactly in the replay.

Add a test case by subclassing TestCase and listing an instance in
TEST_CASES at the bottom.
"""

import os

from protocol import topic_fault, TOPIC_NODE_FAILURE, TOPIC_SYSTEM_READY

MONITOR_TIMEOUT = float(os.environ.get('MONITOR_TIMEOUT', '5.0'))
TOPIC_RECOVERED = 'sead/monitor/worker_recovered'


class TestCase:
    key = ''
    title = ''
    description = ''
    # phase -> (label, level); level is one of ok | info | warn | fail
    phases = {'idle': ('not run', 'ok')}
    busy_phases = ()            # phases in which the test case cannot be started again
    node_status = ''            # status line of the target node in the system diagram

    def __init__(self, worker):
        self.worker = worker

    def commands(self):
        """[(topic, payload)] published to start the test case."""
        return []

    def observe(self, topic, data, phase):
        """One MQTT message (data: parsed JSON or str). Return None, or
        (new_phase, message, starts_run): new_phase None keeps the phase and
        only adds the message to the test case's history."""
        return None

    def progress(self, phase, worker):
        """Optional progress bar for the current phase: {'label', 'pct'}.
        worker: the target worker's entry from the workers list."""
        return None

    def info(self):
        return {'key': self.key, 'title': self.title, 'description': self.description,
                'worker': self.worker}


class HeartbeatFailure(TestCase):
    """The target worker stops sending heartbeats (and stops planning) while
    its process keeps running. Expected: the monitor's timer for it expires,
    the monitor sends it a restart signal and broadcasts a node failure, the
    system suspends, the worker exits and Docker restarts it, the voter
    restarts and broadcasts ready, and the system resumes."""

    key = 'heartbeat_failure'
    title = 'Heartbeat failure'
    phases = {
        'idle':       ('not run', 'ok'),
        'injected':   ('heartbeats stopped', 'warn'),
        'detected':   ('failure detected: restart signal sent, system suspended', 'fail'),
        'restarting': ('restarting (container)', 'fail'),
        'recovered':  ('recovered', 'ok'),
    }
    busy_phases = ('injected', 'detected', 'restarting')
    node_status = 'heartbeat failure (test case): no heartbeats, no planning'

    @property
    def description(self):
        return (f'{self.worker} stops sending heartbeats. The monitor detects it after '
                f'{MONITOR_TIMEOUT:g} s, restarts it and suspends the system until the '
                f'voter is ready again.')

    def commands(self):
        return [(topic_fault(self.worker), self.key)]

    def observe(self, topic, data, phase):
        w = self.worker
        if topic == topic_fault(w) and data == self.key:
            return 'injected', f'heartbeat failure injected on {w} (no heartbeats, no planning)', True
        if phase == 'idle':
            return None
        if topic == TOPIC_NODE_FAILURE and isinstance(data, dict) and data.get('node') == w \
                and phase == 'injected':
            return ('detected', f'monitor: no heartbeat for {MONITOR_TIMEOUT:g} s -> '
                                f'restart signal + node failure broadcast', False)
        if topic == f'sead/workers/{w}/status' and data == 'offline' \
                and phase in ('injected', 'detected'):
            return 'restarting', f'{w} exited; Docker restarts the container', False
        if topic == TOPIC_SYSTEM_READY and phase in ('detected', 'restarting'):
            return None, 'voter restarted: system ready, components resume', False
        if topic == TOPIC_RECOVERED and isinstance(data, dict) and data.get('worker_id') == w:
            return 'recovered', f'{w} back: heartbeat resumed (seq 0)', False
        return None

    def progress(self, phase, worker):
        age = (worker or {}).get('age_s')
        if phase != 'injected' or age is None:
            return None
        return {'label': f'no heartbeat for {age:.1f} s of {MONITOR_TIMEOUT:g} s (monitor timeout)',
                'pct': min(100.0, 100.0 * age / MONITOR_TIMEOUT)}


TEST_WORKER = os.environ.get('TEST_WORKER', 'worker-2')

TEST_CASES = {tc.key: tc for tc in [
    HeartbeatFailure(TEST_WORKER),
]}
