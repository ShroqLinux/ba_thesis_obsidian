"""
Per-task hashes for a plan, as input to the voter.

Each task in a plan gets a unique, deterministic task ID (its position in the
plan). The hash of a task is computed over its task ID, its name and its
parameters. The result is an immutable, ordered sequence of TaskHash records:
index i always holds the hash of plan step i, so the voter can compare the
sequences of several nodes element by element (O(n)) and report the exact
task and node where they diverge.

Python's built-in hash() is NOT used: it is salted per process
(PYTHONHASHSEED), so the same task would hash differently on different nodes.
SHA-256 over a canonical encoding gives the same value on every node.
"""

import hashlib
import json
from dataclasses import dataclass
from typing import Tuple


@dataclass(frozen=True)
class TaskHash:
    task_id: str          # unique within the plan, e.g. 'T03'
    name: str             # task name, e.g. 'suppress_radar'
    params: Tuple         # task parameters, e.g. ('uav1', 'radar1')
    hash: str             # hex SHA-256 digest

    def to_dict(self):
        return {'task_id': self.task_id, 'name': self.name,
                'params': list(self.params), 'hash': self.hash}


def task_id(index):
    """Unique task ID for the task at position `index` in the plan."""
    return f'T{index:02d}'


def hash_task(tid, name, params):
    """Hash of one task over its task ID, name and parameters.

    The fields are serialised as a JSON array with fixed separators, so the
    encoding is unambiguous (('ab','c') and ('a','bc') differ) and identical
    on every node."""
    payload = json.dumps([tid, name, list(params)], separators=(',', ':'))
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


def hash_plan(plan):
    """Ordered, immutable sequence of TaskHash records for a GTPyhop plan
    (a list of tuples like ('fly_to_area', 'uav1', 'area_a')).

    Returns an empty tuple if there is no plan (GTPyhop returns False)."""
    if not plan:
        return ()
    out = []
    for i, task in enumerate(plan):
        tid, name, params = task_id(i), task[0], tuple(task[1:])
        out.append(TaskHash(tid, name, params, hash_task(tid, name, params)))
    return tuple(out)
