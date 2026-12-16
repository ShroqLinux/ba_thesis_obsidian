Use order of tasks. If task A comes before B, then a probability can be defined for a plausibility, e.g. 0.7-0.9. If a task B cannot happen before C, then probability is lowered, e.g. 0.1-0.3.
Both voter and score are necessary for different purposes. Voter detects which node is differs in its result (for possible error detection) and plausibility reference checks whether a valid result may be used.

# Concept changes after supervisor feedback (16.12.2026)

## Problem
- Same inputs + same DFS = same output, so fault-free workers can never diverge
- The voter is reduced to an equality check, which the workers could do among themselves
- Supervisor: this is a redundant system, not TMR yet

## New concept
- All three workers run on **one drone**, each reading its own sensors
- State is split into global and local state

| | Global state | Local state |
|---|---|---|
| Content | mission-critical data (criterion: any value a precondition reads) | non-critical sensor data |
| Source | synced by the dispatcher | read by each worker |
| Used for | preconditions, i.e. task selection | task parameters |
| Between healthy workers | identical | varies within tolerance |

- Ideas for local state: position, altitude, airspeed, bearing to radar, derived values (heading, time to target)
- "Radar active/silent" selects the method, so it is global

## Worker
- Preconditions read global state only, with no voting tolerance
  - Reason: a tolerance only moves the threshold, so healthy workers could still choose different methods
- Locally measured value needed in a precondition: workers send readings to the dispatcher, which combines them (e.g. median) and distributes the result

## Dispatcher
- New responsibility: sync the global state
- All workers must plan on the same state version

## Voter
1. Compare task IDs: exact match, a different ID indicates a fault
2. Compare values pairwise: |v_A - v_B| <= ε
3. At least one pair agrees: output the median of all three values
4. No pair agrees: report a failure, no output

- A worker outside the tolerance to both others is faulty
- A and C disagree, but both agree with B: valid, output the median
- One ε per parameter, derived from sensor accuracy: ε = 2δ (δ = max. sensor error)
- Derived values: carry the sensor error through the calculation
- Headings: account for wrap-around (359.9° vs. 0.1°)

## Limitations to state
- Faults smaller than ε go undetected
- A wrong global state misleads all workers equally, and the voter can't detect it
- The dispatcher becomes more critical

## Test cases
- [ ] Deviation within tolerance
- [ ] One value outside tolerance
- [ ] Same values, different task ID
- [ ] One worker with an outdated global state
- [ ] A matches B, B matches C, A doesn't match C
- [ ] No pair agrees

## Text changes
- [ ] Remove systems engineering: V-model paragraph and figure, "left side of the V-model" wording, check the IPO passage
- [ ] State the top-down approach as the method
- [ ] Rephrase "replicated planners only add fault tolerance if they produce comparable plans" (only holds for wrong plans, not crashes)
- [ ] Reverse and justify the decision against inexact voting
- [ ] Restrict hash comparison to task IDs
- [ ] Update function allocation, interfaces and affected figures (worker, dispatcher, voter)

## Open
- [ ] List all SEAD preconditions and the variables they read (= global state)
- [ ] Choose the local state variables and their ε
- [ ] Define what happens after the voter reports a failure
- [ ] Define how a worker with an outdated state version is handled