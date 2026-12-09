"""
Shared MQTT topics and message helpers for dispatcher, workers and voter.

input_task   (dispatcher -> workers), JSON, QoS 1:
    {"request_id": "1796819341-2", "run_id": "1796819341", "source": "dispatcher",
     "scenario": "area_b", "title": "...",
     "mission": [["suppress_enemy_radar", "uav1", "radar1"]],
     "state": {"drone_ready": {"uav1": true}, ...}, "ts": 1796819341.8}

plan_result  (each worker -> voter), JSON, QoS 1:
    {"request_id": "1796819341-2", "scenario": "area_b", "worker_id": "worker-2",
     "success": true, "plan": [["fly_to_area", "uav1", "area_b"], ...],
     "hashes": [{"task_id": "T00", "name": ..., "params": [...], "hash": ...}, ...],
     "tree": [...decomposition tree, see planner.py...],
     "planning_ms": 0.4, "ts": ...}

source is "dispatcher" or "web" (a scenario run from the web UI).
input_task also carries "events": world events applied during execution.

sead/workers/<id>/execution  (each worker), JSON, QoS 1: one message per
    execution step of the worker's plan for a request (see
    planner.execute_plan), e.g.
    {"request_id": ..., "worker_id": "worker-1", "event": "done", "step": 2,
     "action": ["suppress_radar", "uav1", "radar1"], "state": {...}, "ts": ...}
"""

import time

TOPIC_INPUT_TASK = 'input_task'
TOPIC_PLAN_RESULT = 'plan_result'
TOPIC_HEARTBEAT = 'sead/workers/+/heartbeat'
TOPIC_EXECUTION = 'sead/workers/+/execution'
TOPIC_VOTER_EVENTS = 'voter/events'               # JSON per request state change
TOPIC_VOTER_ONLINE = 'voter/online'               # "online"/"offline", retained

# Failure handling
TOPIC_NODE_FAILURE = 'system/node_failure'  # monitor -> all: a node failed, suspend
TOPIC_SYSTEM_READY = 'system/ready'         # voter -> all: restarted, resume


def topic_restart(worker_id):
    """monitor -> one worker: restart yourself"""
    return f'sead/workers/{worker_id}/restart'


def topic_fault(worker_id):
    """web UI -> one worker: inject a fault ("hang": stop heartbeats)"""
    return f'sead/workers/{worker_id}/fault'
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
        'events': sc['events'],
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
