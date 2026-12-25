"""
Simulated onboard sensors of a worker node (thesis: fig:worker-data).

Each worker reads its own sensors for the current conditions of the drone
(position, heading, airspeed, altitude, fuel) and its passive (ESM)
measurements of the radar (bearing from the drone, estimated position).
This is its local state: it is not distributed by the dispatcher, and
every worker's reading differs slightly from the others' in value. The true
conditions come from the scenario (sead_htn.true_conditions); each reading
adds a bounded sensor error.

The errors are bounded so that two fault-free readings always lie within
the voter's threshold eps of each other (params.LOCAL):
    position        within 4.0 m of the true position     (eps 13 m)
    heading         within 0.6 deg                         (eps 2.1 deg)
    airspeed        within 1.5 kn                          (eps 4.2 kn)
    altitude        within 5.0 m                           (eps 15 m)
    fuel            within 2.0 kg                          (eps 6 kg)
    radar_bearing   within 1.0 deg                         (eps 3 deg)
    radar_position  within 80 m of the true position       (eps 250 m)
"""

import math
import random

import sead_htn

ERROR = {'position': 4.0, 'heading': 0.6, 'airspeed': 1.5, 'altitude': 5.0, 'fuel': 2.0,
         'radar_bearing': 1.0, 'radar_position': 80.0}


def _point(true, radius, rng):
    """A position reading: uniform in the disc of `radius` around `true`."""
    r = radius * math.sqrt(rng.random())
    a = rng.uniform(0, 2 * math.pi)
    return [round(true[0] + r * math.cos(a), 1), round(true[1] + r * math.sin(a), 1)]


def _angle(true, err, rng):
    return round((true + rng.uniform(-err, err)) % 360.0, 1) % 360.0   # 359.96 -> 0.0, not 360.0


def _scalar(true, err, rng):
    return round(true + rng.uniform(-err, err), 1)


def read(scenario_key, rng=random):
    """One reading of every sensor for a scenario, as local state:
        {'position': {drone: [x, y]}, 'heading': {drone: deg}, 'airspeed': {drone: kn},
         'altitude': {drone: m}, 'fuel': {drone: kg},
         'radar_bearing': {radar: deg}, 'radar_position': {radar: [x, y]}}"""
    true = sead_htn.true_conditions(scenario_key)
    local = {var: {} for var in ERROR}
    for d, t in true['drones'].items():
        local['position'][d] = _point(t['position'], ERROR['position'], rng)
        local['heading'][d] = _angle(t['heading'], ERROR['heading'], rng)
        for var in ('airspeed', 'altitude', 'fuel'):
            local[var][d] = _scalar(t[var], ERROR[var], rng)
    for r, t in true['radars'].items():
        local['radar_bearing'][r] = _angle(t['bearing'], ERROR['radar_bearing'], rng)
        local['radar_position'][r] = _point(t['position'], ERROR['radar_position'], rng)
    return local


def shift(local, var, offset):
    """Test cases "changing outlier" and "no agreement": copy of the local
    state with sensor `var` shifted by `offset` (in its unit; a position is
    shifted along x), so that the reading lies outside the voter's tolerance."""
    out = {k: dict(v) for k, v in local.items()}
    for key, v in out[var].items():
        if isinstance(v, list):
            out[var][key] = [round(v[0] + offset, 1), v[1]]
        elif var in ('heading', 'radar_bearing'):
            out[var][key] = round((v + offset) % 360.0, 1) % 360.0
        else:
            out[var][key] = round(v + offset, 1)
    return out
