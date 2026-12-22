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

Note 18/12

## Global and local states

To keep worker nodes consistent, the concept separates two kinds of state:

- **Global state:** mission-critical data, synchronized by the dispatcher so that all worker nodes plan on the same basis.
- **Local state:** non-mission-critical sensor data that each worker node reads itself. Values and timing may differ slightly, amplified by hardware delays (e.g. memory access, bus contention) [@oliveira_shared_2024] and varying computation times.

Three synchronization points bound these differences:

1. **sync1:** the dispatcher distributes the global state, and worker nodes read local data within a bounded time window, assuming a synchronized local time base.
2. **sync2:** follows the computation, as worker nodes may finish at different times.
3. **sync3:** lies between the voter's resolution and the decision on how its result is used.

to be summarized:
Not all data requires the same degree of consistency. The global state determines which tasks are selected and must therefore be identical at all worker nodes. For local data, a weaker form of consistency is sufficient: the worker nodes are located on the same drone and observe the same environment at nearly the same time, so their readings can be assumed to be close to each other without being identical. Synchronizing them further is not only unnecessary but would also reduce the independence of the worker nodes, since a single faulty reading could then affect all of them. Small deviations are therefore accepted as part of normal operation, whereas large deviations indicate a fault.

new:

The voter receives a task plan from each of the three worker nodes and has to decide whether they agree. A task plan is an ordered sequence of tasks with their parameters, and these two parts call for different criteria. The tasks are selected based on the global state, so fault-free worker nodes must arrive at the same sequence. The parameters, in contrast, may depend on local data and can differ slightly even without a fault. Requiring complete plans to be identical would therefore reject fault-free worker nodes, whereas ignoring the parameters would leave faulty values undetected. For this reason, the voter compares the plans task by task: the task identifiers must match exactly, while the parameters must agree within a tolerance.

Each primitive task can therefore be assigned a unique identifier, and for each of its parameters it can be specified how the voter compares it. Parameters taken from the global state must match exactly, whereas parameters derived from local data are compared within a tolerance suited to their type.

Exact comparison of global parameters assumes that all worker nodes use the same number format and the same implementation, so that a distributed value is represented identically at each node. In practice, dissimilar hardware or software may introduce small rounding differences, which could be accommodated by permitting a deviation of a few least significant bits (LSB). This is not considered further here.

limitations: identical software and hardware means that a design fault would affect all workers in the same way, and the voter couldn't detect it.

to do: introduce concept of what was mission-critical means in introdction section

For local parameters, the voter must distinguish expected variation from a fault. This requires two definitions for each parameter: how the difference between two values is measured, and up to which limit it is accepted.

Need to change dispatcher logic (plans no longer identical)

## Revised changes

```mermaid
flowchart LR
    subgraph OLD["Before"]
        direction TB
        O1["Identical input<br/>for all workers"] --> O2["Identical task plans"]
        O2 --> O3["Voter compares hashes"]
        O3 --> O4["Any difference = fault"]
    end
    subgraph NEW["Revised"]
        direction TB
        G["Global state<br/>synced by dispatcher"] --> T["Task selection"]
        L["Local state<br/>own sensors per worker"] --> P["Local task parameters"]
        T --> X["Voter: exact match<br/>task IDs, global parameters"]
        P --> I["Voter: inexact match<br/>d(x_i, x_med) ≤ ε"]
        X --> R["Majority: result with x_med<br/>No majority: failure"]
        I --> R
    end
    OLD ==> NEW
```

## Interaction model

```mermaid
sequenceDiagram
    participant S as Data sources
    participant D as Dispatcher
    participant W as Worker nodes (x3)
    participant V as Voter
    participant M as Monitor
    participant A as Downstream systems

    Note over D,A: Active
    loop Periodically
        W->>M: heartbeat
    end
    S->>D: mission-critical data
    D->>W: global state and goal
    Note over D,W: sync1
    W->>W: read own sensors (local state)
    W->>W: compute task plan
    W->>V: task plan
    Note over W,V: sync2
    V->>V: compare tasks and parameters
    V->>D: vote result
    Note over D,V: sync3
    alt result usable
        D->>A: voted task plan
    else no majority
        D->>D: discard result
    end

    Note over D,A: Failure of a worker node
    M->>M: heartbeat timeout
    M-->>D: halt
    M-->>V: halt, clear state
    M-->>W: halt, clear state
    Note over D,A: Standby until the node has restarted
    W-->>M: ready
    W-->>D: ready
    D->>D: restart cycle
```

Add intro for sync points

change all sections (7 places) where hashes were mentioned. DONE.    Test cases need to be rewritten

change dispatcher to use first plan received, NOT arbitrary selection DONE

estimated WCET can be determined because of DFS

logic change: voter must select final task plan, subsequent changes in functional logic must be added. Worker nodes no longer send their plan to dispatcher, voter does. Figures must be adjusted accordingly.