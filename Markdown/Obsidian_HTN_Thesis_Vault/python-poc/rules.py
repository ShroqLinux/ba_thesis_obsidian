"""
Rule set of the dispatcher (thesis: fig. rule-check).

Tasks in a plan are ordered in their sequence of execution, so the check is
done per pair of subsequent tasks (A, B): if the rule set allows B to follow
A, the pair passes; otherwise it fails. Pairs are checked in order and the
first failing pair discards the whole plan; the plan is only used if every
pair passes.

The rule set is an allowlist derived from the orderings in the SEAD HTN
(sead_htn.py): for every task, the tasks that may directly follow it. A pair
that is not listed fails.

    m0: fly_to_area -> find_radar -> suppress_radar -> check_result -> return_to_base
    m1: find_radar = listen_passively
    m2: find_radar = act_as_decoy -> listen_passively
"""

ALLOWED_SUCCESSORS = {
    'fly_to_area':      ['listen_passively', 'act_as_decoy'],   # first task of find_radar (m1 / m2)
    'act_as_decoy':     ['listen_passively'],                   # m2
    'listen_passively': ['suppress_radar'],                     # find_radar done
    'suppress_radar':   ['check_result'],
    'check_result':     ['return_to_base'],
    'return_to_base':   [],                                     # last task of the mission
}


def check_pair(a, b):
    """True if task name `b` may follow task name `a`."""
    return b in ALLOWED_SUCCESSORS.get(a, [])


def check_plan(plan):
    """Check a plan [[name, *params], ...] pair by pair, in order.

    Yields one result per checked pair:
        {'index': i, 'a': name_i, 'b': name_i+1, 'pass': bool}
    and stops after the first failing pair (the plan is discarded then).
    A plan with fewer than two tasks has no pairs and passes."""
    for i in range(len(plan) - 1):
        a, b = plan[i][0], plan[i + 1][0]
        ok = check_pair(a, b)
        yield {'index': i, 'a': a, 'b': b, 'pass': ok}
        if not ok:
            return


def rule_set():
    """The rule set as a JSON-serialisable list of allowed pairs."""
    return [{'a': a, 'b': b} for a, succ in ALLOWED_SUCCESSORS.items() for b in succ]
