"""
HTN for a SEAD (Suppression of Enemy Air Defenses) mission, implemented
with GTPyhop. Mirrors fig:htn-sead in the thesis:

    suppress-enemy-radar                       (compound)
      m0: standard SEAD        [pre: drone ready]
        fly-to-area                            (primitive)
        find-radar                             (compound)
          m1: passive search   [pre: radar emitting]
            listen-passively                   (primitive)
          m2: decoy search     [pre: radar silent]
            act-as-decoy                       (primitive)
            listen-passively                   (primitive)
        suppress-radar                         (primitive)
        check-result                           (primitive)
        return-to-base                         (primitive)

Run:  python3 sead_htn.py
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), 'GTPyhop'))
import gtpyhop
from task_hash import hash_plan

domain_name = 'sead'
gtpyhop.Domain(domain_name)


###############################################################################
# State (facts of tab:htn-operators in the thesis)
#
#   drone_ready[d]       drone is fuelled, armed and healthy (precondition of m0)
#   at_base[d]           drone is at its base
#   at_area[d]           drone is in the target area
#   radar_emitting[r]    radar is actively emitting
#   radar_silent[r]      radar is silent
#   radar_located[r]     drone has a fix on the radar's position
#   radar_suppressed[r]  radar has been suppressed
#   result_checked[r]    battle damage assessment has been performed
#
# All facts are independent booleans, as in the operator table: nothing in
# the domain forbids e.g. radar_emitting and radar_silent being true together.
# radar_area[r] (static, area where the radar is suspected) is no fact of the
# table: it is only read by m0 to fill in the area argument of fly_to_area.

def initial_state(name, radar_emitting, drone_ready=True):
    """uav1 at its base, radar1 in area_a, emitting or silent."""
    return scenario_state(name, {'uav1': drone_ready},
                          {'radar1': ('area_a', radar_emitting)})


def scenario_state(name, drones, radars):
    """Drones {drone: ready}, all at their base; radars {radar: (area,
    emitting)}, silent = not emitting, not located, suppressed or checked."""
    s = gtpyhop.State(name)
    s.drone_ready = dict(drones)
    s.at_base = {d: True for d in drones}
    s.at_area = {d: False for d in drones}
    s.radar_area = {r: a for r, (a, _) in radars.items()}
    s.radar_emitting = {r: e for r, (_, e) in radars.items()}
    s.radar_silent = {r: not e for r, (_, e) in radars.items()}
    s.radar_located = {r: False for r in radars}
    s.radar_suppressed = {r: False for r in radars}
    s.result_checked = {r: False for r in radars}
    return s


###############################################################################
# Primitive tasks (actions), exactly as tab:htn-operators:
#
#   operator          precondition     effects
#   fly-to-area       at-base          +at-area, -at-base
#   act-as-decoy      at-area          +radar-emitting, -radar-silent
#   listen-passively  radar-emitting   +radar-located
#   suppress-radar    radar-located    +radar-suppressed
#   check-result      at-area          +result-checked
#   return-to-base    at-area          +at-base, -at-area
#
# Each returns the updated state if its precondition holds, otherwise None.

def fly_to_area(state, d, area):
    if state.at_base[d]:
        state.at_area[d] = True
        state.at_base[d] = False
        return state


def act_as_decoy(state, d, r):
    # The drone mimics a high-value target to provoke the radar into emitting.
    if state.at_area[d]:
        state.radar_emitting[r] = True
        state.radar_silent[r] = False
        return state


def listen_passively(state, d, r):
    # Passive ESM sensing only works if the radar is emitting.
    if state.radar_emitting[r]:
        state.radar_located[r] = True
        return state


def suppress_radar(state, d, r):
    if state.radar_located[r]:
        state.radar_suppressed[r] = True
        return state


def check_result(state, d, r):
    if state.at_area[d]:
        state.result_checked[r] = True
        return state


def return_to_base(state, d):
    if state.at_area[d]:
        state.at_base[d] = True
        state.at_area[d] = False
        return state


gtpyhop.declare_actions(fly_to_area, listen_passively, act_as_decoy,
                        suppress_radar, check_result, return_to_base)


###############################################################################
# Compound tasks (methods)
# Each returns a list of subtasks if its precondition holds, otherwise None.

# --- suppress_enemy_radar -----------------------------------------------------

def m0_standard_sead(state, d, r):
    """pre: drone ready"""
    if state.drone_ready[d]:
        area = state.radar_area[r]
        return [('fly_to_area', d, area),
                ('find_radar', d, r),
                ('suppress_radar', d, r),
                ('check_result', d, r),
                ('return_to_base', d)]


gtpyhop.declare_task_methods('suppress_enemy_radar', m0_standard_sead)


# --- find_radar ---------------------------------------------------------------

def m1_passive_search(state, d, r):
    """pre: radar emitting"""
    if state.radar_emitting[r]:
        return [('listen_passively', d, r)]


def m2_decoy_search(state, d, r):
    """pre: radar silent"""
    if state.radar_silent[r]:
        return [('act_as_decoy', d, r),
                ('listen_passively', d, r)]


gtpyhop.declare_task_methods('find_radar', m1_passive_search, m2_decoy_search)


###############################################################################
# Scenarios

MISSION = [('suppress_enemy_radar', 'uav1', 'radar1')]


def _second_radar_state():
    """radar1 was suppressed by an earlier sortie (and is silent now)."""
    s = scenario_state('s_second_radar', {'uav1': True},
                       {'radar1': ('area_a', False), 'radar2': ('area_c', False)})
    s.radar_located['radar1'] = True
    s.radar_suppressed['radar1'] = True
    s.result_checked['radar1'] = True
    return s


def _corrupted_state():
    """Faulty sensor reading / corrupted data: radar1 is reported as
    suppressed although it was never located. suppress_radar requires
    radar_located and no operator removes radar_located, so no execution of
    the domain produces this state."""
    s = initial_state('s_corrupted', radar_emitting=True)
    s.radar_suppressed['radar1'] = True       # contradicts radar_located = False
    return s


def _contradictory_state():
    """Test case "contradictory initial state": the sensors report radar1 as
    emitting AND as silent. The preconditions of m1 (radar emitting) and m2
    (radar silent) both hold; the planner selects m1, the first applicable
    method."""
    s = initial_state('s_contradictory', radar_emitting=True)
    s.radar_silent['radar1'] = True           # contradicts radar_emitting = True
    return s


# Each scenario: initial state, optional mission (default MISSION) and
# optional world events during execution.
# An event {'after_step': i, 'set': (var, key, value)} changes the real world
# after plan step i has been executed (the planner does not know about it).
SCENARIOS = {
    'emitting': {
        'title': 'Radar emitting',
        'description': 'Radar is active; expect m1 (passive search).',
        'state': lambda: initial_state('s_emitting', radar_emitting=True),
        'events': [],
    },
    'silent': {
        'title': 'Radar silent',
        'description': 'Radar is off; expect m2 (decoy search).',
        'state': lambda: initial_state('s_silent', radar_emitting=False),
        'events': [],
    },
    'not_ready': {
        'title': 'Drone not ready',
        'description': 'm0 precondition fails; no plan exists.',
        'state': lambda: initial_state('s_not_ready', radar_emitting=True,
                                       drone_ready=False),
        'events': [],
    },
    'shutdown': {
        'title': 'Radar shuts off on arrival',
        'description': 'Planned with m1, but the radar goes silent after '
                       'fly_to_area, so listen_passively fails during execution.',
        'state': lambda: initial_state('s_shutdown', radar_emitting=True),
        'events': [{'after_step': 0, 'set': ('radar_emitting', 'radar1', False)},
                   {'after_step': 0, 'set': ('radar_silent', 'radar1', True)}],
    },
    'area_b': {
        'title': 'Silent radar in area B',
        'description': 'radar1 is suspected in area_b and silent; m2 with '
                       'different parameters than "Radar silent".',
        'state': lambda: scenario_state('s_area_b', {'uav1': True},
                                        {'radar1': ('area_b', False)}),
        'events': [],
    },
    'backup_drone': {
        'title': 'Backup drone',
        'description': 'uav1 is not ready, so the mission is given to the '
                       'ready backup uav2; radar emitting, m1.',
        'state': lambda: scenario_state('s_backup',
                                        {'uav1': False, 'uav2': True},
                                        {'radar1': ('area_a', True)}),
        'mission': [('suppress_enemy_radar', 'uav2', 'radar1')],
        'events': [],
    },
    'second_radar': {
        'title': 'Second radar site',
        'description': 'radar1 is already suppressed; target radar2 in '
                       'area_c, which is silent, m2.',
        'state': lambda: _second_radar_state(),
        'mission': [('suppress_enemy_radar', 'uav1', 'radar2')],
        'events': [],
    },
    'corrupted': {
        'title': 'Corrupted sensor data',
        'description': 'Inconsistent input: radar1 reported as suppressed '
                       'without ever being located. The HTN does not check '
                       'consistency.',
        'state': lambda: _corrupted_state(),
        'events': [],
    },
    'duplicated_mission': {
        'title': 'Duplicated mission task',
        'description': 'Faulty mission: suppress_enemy_radar(uav1, radar1) is given twice. '
                       'Every worker plans two sorties back to back; return_to_base -> '
                       'fly_to_area is not in the rule set.',
        'state': lambda: initial_state('s_duplicated', radar_emitting=True),
        'mission': MISSION + MISSION,
        'events': [],
    },
    'contradictory': {
        'title': 'Contradictory initial state',
        'description': 'Faulty sensors: radar1 reported as emitting and as silent '
                       'at the same time: m1 and m2 both apply, m1 is selected.',
        'state': lambda: _contradictory_state(),
        'events': [],
    },
}


def mission_of(sc):
    return sc.get('mission', MISSION)


def main():
    gtpyhop.verbose = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    gtpyhop.print_domain()

    for key, sc in SCENARIOS.items():
        print('=' * 72)
        print(f"Scenario '{key}': {sc['title']} -- {sc['description']}")
        print('=' * 72)
        plan = gtpyhop.find_plan(sc['state'](), mission_of(sc))
        for th in hash_plan(plan):
            print(f'    {th.task_id}  {th.hash[:16]}  {th.name}{th.params}')


if __name__ == '__main__':
    main()
