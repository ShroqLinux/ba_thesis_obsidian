"""
Parameter specification of the SEAD domain, shared by the workers and the
voter (thesis: subsection Voter, tab:local-parameters).

Every parameter of a primitive task is either
  - global: derived from the global state (distributed by the dispatcher),
    identical at every fault-free worker; the voter compares it exactly, or
  - local:  derived from the worker's own sensors (local state), slightly
    different at every worker; the voter compares it by a distance measure
    d and a threshold eps (inexact voting).

The voting rule is the same for every local parameter: a reference value
x_med is selected, and a value x_i is accepted if d(x_i, x_med) <= eps. The
reference is the value closest to the others (smallest sum of distances).
For three scalar values this is their median; a position has no middle
value, so the position closest to the other two is used (fig:position-vote).

This module does not import GTPyhop, so the voter can use it.
"""

import math

# Local parameters (tab:local-parameters): unit, distance measure, threshold.
# The names are also the names of the local state variables (sensors.py).
LOCAL = {
    # the drone's own conditions
    'position':       {'unit': 'm',  'kind': 'position', 'eps': 13.0},   # [x, y] in m
    'heading':        {'unit': '°',  'kind': 'angle',    'eps': 2.1},    # degrees, 0..360
    'airspeed':       {'unit': 'kn', 'kind': 'scalar',   'eps': 4.2},
    'altitude':       {'unit': 'm',  'kind': 'scalar',   'eps': 15.0},
    'fuel':           {'unit': 'kg', 'kind': 'scalar',   'eps': 6.0},
    # the radar, as measured by the drone's passive (ESM) sensors
    'radar_bearing':  {'unit': '°',  'kind': 'angle',    'eps': 3.0},    # from the drone
    'radar_position': {'unit': 'm',  'kind': 'position', 'eps': 250.0},  # estimated [x, y]
}

# Parameter names of every primitive task, in argument order. A name listed
# in LOCAL is a local parameter, every other one is global.
ACTION_PARAMS = {
    'fly_to_area':      ['drone', 'area', 'position', 'heading', 'airspeed'],
    'act_as_decoy':     ['drone', 'radar', 'altitude'],
    'listen_passively': ['drone', 'radar', 'radar_bearing'],
    'suppress_radar':   ['drone', 'radar', 'radar_position'],
    'check_result':     ['drone', 'radar'],
    'return_to_base':   ['drone', 'fuel'],
}


def is_local(name):
    return name in LOCAL


def distance(name, a, b):
    """d(a, b) of local parameter `name`."""
    kind = LOCAL[name]['kind']
    if kind == 'position':
        return math.hypot(a[0] - b[0], a[1] - b[1])
    if kind == 'angle':
        diff = abs(a - b) % 360.0
        return min(diff, 360.0 - diff)
    return abs(a - b)


def reference(name, values):
    """Reference x_med of local parameter `name` among `values`
    {worker: value}: the value with the smallest sum of distances to the
    others (the median of three scalars; for a position, the one closest to
    the other two). Ties go to the first worker in `values`.
    Returns (worker, value)."""
    items = list(values.items())
    return min(items, key=lambda wv: sum(distance(name, wv[1], v) for _, v in items))


def task_set(plan):
    """The task set a worker sends to the voter: for every task of the plan
    its position (task_id), name and parameters, each marked global or local.
        [{'task_id': 'T00', 'name': 'fly_to_area',
          'params': [{'name': 'drone', 'scope': 'global', 'value': 'uav1'}, ...]}, ...]
    Empty if there is no plan."""
    out = []
    for i, task in enumerate(plan or []):
        name, args = task[0], list(task[1:])
        names = ACTION_PARAMS.get(name, [])
        params = []
        for j, value in enumerate(args):
            pname = names[j] if j < len(names) else f'arg{j}'
            params.append({'name': pname, 'scope': 'local' if is_local(pname) else 'global',
                           'value': value})
        out.append({'task_id': f'T{i:02d}', 'name': name, 'params': params})
    return out


def fmt(name, value):
    """A parameter value for people (logs, UI)."""
    if name in LOCAL:
        unit = LOCAL[name]['unit']
        if LOCAL[name]['kind'] == 'position':
            return f'({value[0]:.1f}, {value[1]:.1f}) {unit}'
        return f'{value:.1f} {unit}'
    return str(value)
