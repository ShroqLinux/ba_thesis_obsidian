"""
Simulated onboard sensors of a worker node (thesis: fig:worker-data).

Each worker reads its own sensors for the current conditions of the drone
(position, heading, airspeed). This is its local state: it is not
distributed by the dispatcher, and every worker's reading differs slightly
from the others' in value. The true conditions come from the scenario
(sead_htn.true_conditions); each reading adds a bounded sensor error.

The errors are bounded so that two fault-free readings always lie within
the voter's threshold eps of each other (params.LOCAL):
    position  within 4.0 m of the true position   (eps 13 m)
    heading   within 0.6 deg                       (eps 2.1 deg)
    airspeed  within 1.5 kn                        (eps 4.2 kn)
"""

import math
import random

import sead_htn

ERROR = {'position': 4.0, 'heading': 0.6, 'airspeed': 1.5}


def read(scenario_key, rng=random):
    """One reading of every drone's sensors for a scenario:
        {'position': {drone: [x, y]}, 'heading': {drone: deg},
         'airspeed': {drone: kn}}"""
    local = {'position': {}, 'heading': {}, 'airspeed': {}}
    for drone, true in sead_htn.true_conditions(scenario_key).items():
        r = ERROR['position'] * math.sqrt(rng.random())          # uniform in the disc
        a = rng.uniform(0, 2 * math.pi)
        x, y = true['position']
        local['position'][drone] = [round(x + r * math.cos(a), 1), round(y + r * math.sin(a), 1)]
        h = true['heading'] + rng.uniform(-ERROR['heading'], ERROR['heading'])
        local['heading'][drone] = round(h % 360.0, 1) % 360.0      # 359.96 -> 0.0, not 360.0
        local['airspeed'][drone] = round(true['airspeed'] +
                                         rng.uniform(-ERROR['airspeed'], ERROR['airspeed']), 1)
    return local
