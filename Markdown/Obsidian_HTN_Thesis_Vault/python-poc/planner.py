"""
HTN planning with decomposition tree, shared by the worker and the web UI.

plan_with_tree() uses the same algorithm as GTPyhop's seek_plan for tasks and
actions (depth-first, methods tried in declaration order, backtracking on
failure), written as generators so the chosen decomposition can be returned
as a tree. plan_request() turns an input_task message into a plan_result
message and cross-checks the plan against gtpyhop.find_plan.
"""

import time

import sead_htn                      # registers the domain  # noqa: F401
from sead_htn import gtpyhop
from protocol import state_from_dict, state_to_dict, mission_from_json
from task_hash import hash_plan

DOMAIN = gtpyhop.current_domain
ACTIONS = DOMAIN._action_dict
METHODS = {k: v for k, v in DOMAIN._task_method_dict.items()
           if not k.startswith('_verify')}


###############################################################################
# Helpers

def state_dict(state):
    return {k: v for k, v in vars(state).items() if k != '__name__'}


def precondition(method):
    doc = (method.__doc__ or '').strip()
    return doc[4:].strip() if doc.startswith('pre:') else doc


class _Probe:
    """Fake state where every lookup returns `value`. Used only to discover a
    method's subtask *names* for the static HTN view, independent of whether
    the method applies in the current state."""
    def __init__(self, value):
        self._v = value

    def __getattr__(self, name):
        v = self._v
        return type('D', (), {'__getitem__': lambda self, k: v})()


def template(task_name, seen=()):
    """Static HTN structure below a task (names only)."""
    if task_name in ACTIONS:
        return {'type': 'action', 'name': task_name, 'args': [], 'status': 'unused'}
    node = {'type': 'task', 'name': task_name, 'args': [], 'methods': []}
    if task_name in seen:
        return node
    for m in METHODS.get(task_name, []):
        subs = None
        for probe in (_Probe(True), _Probe(False)):
            try:
                subs = m(probe, 'x', 'y')
            except Exception:
                subs = None
            if subs:
                break
        node['methods'].append({
            'name': m.__name__, 'pre': precondition(m), 'status': 'unused',
            'children': [template(t[0], seen + (task_name,)) for t in (subs or [])],
        })
    return node


###############################################################################
# Planner that records the decomposition tree.
# Same algorithm as GTPyhop's seek_plan for tasks/actions (depth-first,
# methods tried in declaration order, backtracking on failure), but written
# as generators so the chosen decomposition can be returned as a tree.
# The resulting plan is cross-checked against gtpyhop.find_plan below.

def _refine(state, task):
    name, args = task[0], list(task[1:])
    if name in ACTIONS:
        ns = ACTIONS[name](state.copy(), *args)
        if ns:
            yield ns, [task], {'type': 'action', 'name': name, 'args': args,
                               'status': 'planned'}
        return
    attempts = []
    for m in METHODS[name]:
        subs = m(state, *args)
        if subs is None or subs is False:
            attempts.append((m, 'not_applicable', None))
            continue
        found = False
        for ns, plan, children in _seq(state, subs):
            found = True
            methods = [{'name': mm.__name__, 'pre': precondition(mm), 'status': st,
                        'children': template(name)['methods'][i]['children']}
                       for i, (mm, st, _) in enumerate(attempts)]
            methods.append({'name': m.__name__, 'pre': precondition(m),
                            'status': 'chosen', 'children': children})
            rest = METHODS[name][len(attempts) + 1:]
            tmpl = template(name)['methods']
            for mm in rest:
                idx = METHODS[name].index(mm)
                methods.append({'name': mm.__name__, 'pre': precondition(mm),
                                'status': 'untried', 'children': tmpl[idx]['children']})
            yield ns, plan, {'type': 'task', 'name': name, 'args': args,
                             'methods': methods}
        if not found:
            attempts.append((m, 'failed', None))


def _seq(state, tasks):
    if not tasks:
        yield state, [], []
        return
    for s1, p1, n1 in _refine(state, tasks[0]):
        for s2, p2, n2 in _seq(s1, tasks[1:]):
            yield s2, p1 + p2, [n1] + n2


def plan_with_tree(state, mission):
    for _, plan, nodes in _seq(state, mission):
        step = 0

        def number(n):
            nonlocal step
            if n['type'] == 'action':
                if n['status'] == 'planned':
                    n['step'] = step
                    step += 1
            else:
                for m in n['methods']:
                    for c in m['children']:
                        if m['status'] == 'chosen':
                            number(c)
        for n in nodes:
            number(n)
        return plan, nodes

    # No plan: show why at the top level.
    nodes = []
    for task in mission:
        t = template(task[0])
        t['args'] = list(task[1:])
        for m, tm in zip(METHODS.get(task[0], []), t['methods']):
            subs = m(state, *task[1:])
            tm['status'] = 'not_applicable' if subs in (None, False) else 'failed'
        nodes.append(t)
    return False, nodes


def plan_request(task, worker_id):
    """Plan for one input_task message and build the plan_result message,
    including the decomposition tree."""
    state = state_from_dict(f'req{task["request_id"]}', task['state'])
    mission = mission_from_json(task['mission'])
    t0 = time.perf_counter()
    plan, tree = plan_with_tree(state.copy(), mission)
    planning_ms = (time.perf_counter() - t0) * 1000

    verbose, gtpyhop.verbose = gtpyhop.verbose, 0
    reference = gtpyhop.find_plan(state.copy(), mission)
    gtpyhop.verbose = verbose
    if plan != reference:
        raise RuntimeError(f'tree planner {plan} != gtpyhop.find_plan {reference}')

    return {
        'request_id': task['request_id'],
        'scenario': task.get('scenario'),
        'source': task.get('source'),
        'worker_id': worker_id,
        'success': bool(plan),
        'plan': [list(a) for a in plan] if plan else [],
        'hashes': [h.to_dict() for h in hash_plan(plan)],
        'tree': tree,
        'planning_ms': round(planning_ms, 3),
        'ts': time.time(),
    }


def execute_plan(task, plan, delay, emit, cancel):
    """Simulated execution of `plan` for an input_task, step by step.

    Applies each action to the real (simulated) world, starting from the
    task's initial state, with `delay` seconds per step. World events from the
    task ({'after_step': i, 'set': (var, key, value)}) change the world after
    step i, without the planner knowing. Calls emit(event, **fields) for:
        start   {state, plan}
        running {step, action}
        done    {step, action, state}
        world   {step, change, state}
        failed  {step, action, state}     action preconditions do not hold
        end     {status: success | failed | no_plan | aborted}
    `cancel` (threading.Event) aborts the execution between steps."""
    world = state_from_dict(f'exec-{task["request_id"]}', task['state'])
    emit('start', state=state_to_dict(world), plan=[list(a) for a in plan or []])
    if not plan:
        return emit('end', status='no_plan')
    for i, action in enumerate(plan):
        emit('running', step=i, action=list(action))
        if cancel.wait(delay):
            return emit('end', status='aborted', step=i)
        new_world = ACTIONS[action[0]](world.copy(), *action[1:])
        if not new_world:
            emit('failed', step=i, action=list(action), state=state_to_dict(world))
            return emit('end', status='failed', step=i)
        world = new_world
        emit('done', step=i, action=list(action), state=state_to_dict(world))
        for ev in task.get('events', []):
            if ev['after_step'] == i:
                var, key, value = ev['set']
                getattr(world, var)[key] = value
                emit('world', step=i, change=[var, key, value], state=state_to_dict(world))
    emit('end', status='success')
