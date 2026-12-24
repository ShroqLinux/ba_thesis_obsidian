"""
Shared MQTT topics and message helpers for dispatcher, workers, voter and
monitor.

input_task   (dispatcher -> workers), JSON, QoS 1: the global state
    {"request_id": "1796819341-2", "run_id": "1796819341", "source": "dispatcher",
     "scenario": "area_b", "title": "...",
     "mission": [["suppress_enemy_radar", "uav1", "radar1"]],      high-level task
     "state": {"drone_ready": {"uav1": true}, ...}, "ts": 1796819341.8}   initial state

plan_result  (each worker -> voter), JSON, QoS 1: the worker's task set
    {"request_id": "1796819341-2", "scenario": "area_b", "worker_id": "worker-2",
     "success": true,
     "local_state": {"position": {"uav1": [1203.1, 852.4]}, "heading": {...}, ...},
     "tasks": [{"task_id": "T00", "name": "fly_to_area",
                "params": [{"name": "drone", "scope": "global", "value": "uav1"}, ...,
                           {"name": "heading", "scope": "local", "value": 73.8}, ...]},
               ...],                                   (see params.task_set)
     "plan": [["fly_to_area", "uav1", "area_b", [1203.1, 852.4], 73.8, 95.6], ...],
     "tree": [...decomposition tree, see planner.py...],
     "planning_ms": 0.4, "ts": ...}

voter/final_plan  (voter -> dispatcher), JSON, QoS 1: the final task plan the
    voter compiled from the verified tasks (agreed task names and global
    parameters, reference value x_med of every local parameter); sent only
    if every task was verified:
    {"request_id": ..., "scenario": ..., "source": ...,
     "plan": [["fly_to_area", "uav1", "area_b", [1203.1, 852.4], 73.8, 95.6], ...], "ts": ...}

actuators/task_plan  (dispatcher -> actuators), JSON, QoS 1: the final task
    plan after the rule check passed. The actuators are a black box (not
    simulated); the web UI shows the published plan.
    {"request_id": ..., "scenario": ..., "plan": [...], "ts": ...}

source is "dispatcher" or "web" (a scenario run from the web UI).

sead/activity/<node>  (every component -> web UI), JSON, retained, QoS 1:
    what the component is doing, published by the component itself on
    every change (see Activity), e.g.
    {"node": "worker-2", "state": "sent",
     "text": "task set sent to the voter", "ts": ...}
"""

import json
import time

TOPIC_INPUT_TASK = 'input_task'
TOPIC_PLAN_RESULT = 'plan_result'
TOPIC_HEARTBEAT = 'sead/workers/+/heartbeat'
TOPIC_VOTER_EVENTS = 'voter/events'               # JSON per request state change
TOPIC_VOTER_ONLINE = 'voter/online'               # "online"/"offline", retained
TOPIC_FINAL_PLAN = 'voter/final_plan'             # voter -> dispatcher: final task plan
                                                  # (only if every task was verified)

# Dispatcher rule check (end of the voting cycle)
TOPIC_RULE_CHECK = 'dispatcher/rule_check'        # dispatcher: rule-check state per request
TOPIC_ACTUATORS = 'actuators/task_plan'           # dispatcher -> actuators: final task plan
                                                  # (only if the rule check passed)
TOPIC_RULES = 'dispatcher/rules'                  # the rule set, retained

# Failure handling
TOPIC_NODE_FAILURE = 'system/node_failure'  # monitor -> all: a node failed, suspend
TOPIC_SYSTEM_READY = 'system/ready'         # worker -> all: start-up completed (JSON {node});
                                            # ends the suspension if node is the failed one


# Runtime configuration (retained; set from the web UI, read by every component)
TOPIC_CONFIG = 'system/config'
CONFIG = {
    'demo': False,             # demo mode: artificial delays to make each step visible
}

# Delay between plan calculation and transmission of the task set from a
# worker to the voter (seconds, always applied; demo mode adds its stagger)
PUBLISH_DELAY = 3.0

# Delays used in demo mode (seconds)
DEMO = {
    # Paced so that each phase of a cycle outlasts the monitor's 5 s heartbeat
    # timer: a fault injected at the start of a phase is detected inside it.
    #   publish 3-12 s | voting 12-21 s | rule check 21-31 s | next input at 40 s
    'publish_delay_per_worker': 3.0,   # worker-N publishes its task set after N * this
    'check_delay_per_task': 1.5,       # voter: per task compared
    'rule_check_delay_per_pair': 2.0,  # dispatcher: per task pair checked
    'dispatch_interval': 40.0,         # between dispatcher input tasks
}


def apply_config(payload):
    """Update CONFIG in place from a system/config message (bytes or dict)."""
    import json
    data = json.loads(payload) if isinstance(payload, (bytes, str)) else payload
    for key in CONFIG:
        if key in data:
            CONFIG[key] = bool(data[key])
    return CONFIG


def demo():
    return CONFIG['demo']


def reset_exit(log):
    """system/reset: exit; Docker (restart: unless-stopped) restarts the
    process with empty state."""
    import os
    log('system reset: exiting, Docker restarts this component with empty state')
    time.sleep(0.2)                  # let the log line flush
    os._exit(1)


def topic_restart(worker_id):
    """monitor -> one worker: restart yourself"""
    return f'sead/workers/{worker_id}/restart'


def topic_fault(worker_id):
    """web UI -> one worker: fault of a test case (see test_cases.py), e.g.
    "heartbeat_failure". Retained for faults that must survive a restart of
    the worker ("restart_failure", "init_failure"); an empty retained
    message clears the fault."""
    return f'sead/workers/{worker_id}/fault'


TOPIC_ACTIVITY = 'sead/activity/+'


def topic_activity(node):
    """one component -> web UI: what the component itself is doing (see Activity)"""
    return f'sead/activity/{node}'


class Activity:
    """A component's own report of its current activity, published on every
    change of what it does: JSON, retained, QoS 1, on sead/activity/<node>:
        {"node": "voter", "state": "receiving", "text": "task set from worker-2, 2/3",
         "ts": ..., ...extra fields}
    state is a short keyword of the component, text one line for people.
    Only the web UI reads it; no component acts on another's activity.
    Whether a component is online at all comes from its own online/offline
    topic (last will), not from here."""

    def __init__(self, client, node):
        self.client, self.node = client, node

    def __call__(self, state, text, **fields):
        return self.client.publish(topic_activity(self.node), json.dumps(
            dict(fields, node=self.node, state=state, text=text, ts=time.time())),
            qos=1, retain=True)


TOPIC_RESET = 'system/reset'                # web UI -> all: full reset; every component
                                            # exits and Docker restarts it with empty state
TOPIC_TEST = 'test/case'                    # web UI: a test case started / ended (JSON)
TOPIC_MONITOR_RESTART = 'sead/monitor/restart'   # web UI -> monitor: restart (test cases)
TOPIC_MONITOR_STATUS = 'sead/monitor/status'     # "online" / "offline", retained
TOPIC_DISPATCHER_CONTROL = 'dispatcher/control'   # "start" / "stop"
TOPIC_DISPATCHER_STATUS = 'dispatcher/status'     # JSON, retained


def make_input_task(request_id, scenario_key, source, run_id=None):
    """Build the input_task message for one of sead_htn.SCENARIOS."""
    import sead_htn
    sc = sead_htn.SCENARIOS[scenario_key]
    return {
        'request_id': request_id,
        'run_id': run_id,
        'source': source,
        'scenario': scenario_key,
        'title': sc['title'],
        'mission': [list(t) for t in sead_htn.mission_of(sc)],
        'state': state_to_dict(sc['state']()),
        'ts': time.time(),
    }


def state_to_dict(state):
    """GTPyhop State -> JSON-serialisable dict (state variables only)."""
    return {k: v for k, v in vars(state).items() if k != '__name__'}


def state_from_dict(name, d):
    """JSON dict -> GTPyhop State with the same state variables."""
    from sead_htn import gtpyhop      # lazy: the voter does not need GTPyhop
    s = gtpyhop.State(name)
    for var, value in d.items():
        setattr(s, var, dict(value))
    return s


def mission_from_json(mission):
    """[["task", "arg", ...], ...] -> [("task", "arg", ...), ...]"""
    return [tuple(t) for t in mission]
