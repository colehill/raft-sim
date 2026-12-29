# Testing Strategy and Test Matrix

The test suite is built with Python's standard `unittest` framework. It has no
external dependencies and does not use sleeps, real sockets, threads, or
wall-clock deadlines. Every test is deterministic.

## 1. Running the Suite

From the repository root:

```bash
python3 -m unittest discover -s tests -v
```

Run one module while iterating:

```bash
python3 -m unittest tests.test_election -v
python3 -m unittest tests.test_replication -v
python3 -m unittest tests.test_partitions -v
python3 -m unittest tests.test_safety_and_fuzz -v
```

Run syntax and bytecode validation and the interactive demonstration:

```bash
python3 -m compileall -q raft_sim tests examples
python3 -m examples.partition_demo
```

Latest verified result in this workspace:

```text
Ran 115 tests in 0.464s
OK
```

Exact timing varies slightly by machine, but the suite remains sub-second on a
typical development system.

## 2. Test Inventory

| Test module | Tests | Primary focus |
| --- | ---: | --- |
| `tests/test_messages.py` | 8 | Frozen RPC payloads, indices, terms, entry ordering, receipts |
| `tests/test_log.py` | 10 | One-based log operations, ranges, truncation, term searches |
| `tests/test_network.py` | 15 | Topology groups, isolation, healing, FIFO delivery, drops, stats |
| `tests/test_election.py` | 23 | Timers, vote rules, role transitions, split quorum, stable leader |
| `tests/test_replication.py` | 28 | Follower appends, conflict repair, commit rule, cluster replication |
| `tests/test_partitions.py` | 7 | Quorum loss, stale leaders, log truncation, repeated failover |
| `tests/test_cluster.py` | 18 | Harness API, validation, waiting, diagnostics, invariant checker |
| `tests/test_safety_and_fuzz.py` | 6 | Replay determinism, stale candidates, random partitions, stress |
| **Total** | **115** | |

The fuzz test contains eight parameterized subcases across cluster sizes 3, 4,
5, and 6, so the actual number of scenario executions is larger than the test
method count.

## 3. Requirement Coverage

| Requirement | Primary tests |
| --- | --- |
| Leader election | `tests/test_election.py`, stable-leader tests in `test_cluster.py` |
| Log replication | `tests/test_replication.py`, partition catch-up tests |
| Network partitions | `tests/test_network.py`, `tests/test_partitions.py`, `test_safety_and_fuzz.py` |
| Commit safety | Current-term commit tests, four-node backlog test, invariant tests, fuzz |
| State-machine application | Follower apply tests, cluster convergence, long stale-branch removal |
| Deterministic simulation | Network ordering tests, replay test, sorted harness behavior |
| Diagnostics and errors | Construction validation, timeout reports, invariant checker tests |

## 4. Unit Test Layers

### 4.1 Payload Tests (`test_messages.py`)

These tests validate the immutable data contract before any node logic runs:

- valid terms, commands, and receipts
- rejection of zero/negative/bool terms, empty strings, negative indices
- empty-log sentinel consistency for `RequestVoteRequest`
- `AppendEntriesRequest` prefix sentinel consistency
- coercion of a list of entries to a tuple
- rejection of non-`LogEntry` elements
- nondecreasing entry terms and the `entry.term <= rpc.term` rule
- conflict hint and match index validation
- frozen-instance mutation failure

### 4.2 Log Tests (`test_log.py`)

The log tests establish the indexing contract used by both leader and follower:

- empty log sentinels (`last_index == 0`, `term_at(0) == 0`)
- one-based append and lookup
- inclusive ranges, empty suffix at `last_index + 1`, invalid ranges
- suffix truncation and reusing indices after truncation
- index/term matching, including sentinel index `0`
- first and last index search for a term, including a `max_index` bound
- type checks for constructors and appends

### 4.3 Network Tests (`test_network.py`)

The network tests do not involve Raft nodes. They isolate the transport model:

- initial full connectivity and zeroed statistics
- partition groups: connected within a group, disconnected between groups
- omitted nodes are isolated from every node
- partition validation for empty groups, strings, unknown nodes, and overlap
- replacing an existing partition topology
- `isolate` and `heal`
- fixed-delay FIFO ordering by `(deliver_at, sequence)`
- immediate rejection across an active partition
- dropping an accepted in-flight message when a partition forms before delivery
- delivering an in-flight message if the network heals before its due tick
- exact traffic conservation:
  `attempted = accepted + rejected_on_send` and
  `accepted = delivered + dropped_in_flight + in_flight`
- rejection of backward time, self-send, and unknown endpoints

### 4.4 Election Tests (`test_election.py`)

Election tests combine direct node RPC injection with full cluster scenarios:

- constructor validation and initial follower state
- no campaign before the deadline; campaign at the deadline
- latest log index/term included in vote requests
- single-node immediate leadership without RPCs
- strict-majority victory and leader replication-state initialization
- duplicate, denied, stale-term, and unknown-peer vote responses
- log up-to-date rules across both term and index dimensions
- higher last-log-term beating a longer stale log
- one vote per term and timer reset on vote grant
- stale vote rejection without timer mutation
- higher-term vote updating term while denying a stale candidate without resetting
- higher-term vote forcing a leader to step down
- losing candidate accepting a same-term leader heartbeat
- same-term leader-vs-leader request rejection
- leader step-down on higher-term `AppendEntries`
- heartbeat cadence and immunity from election timeout while leader
- stable five-node cluster leadership over many heartbeats
- no leader in 2-vs-2 groups of a four-node cluster
- timeout diagnostics for an unavailable quorum

### 4.5 Replication Tests (`test_replication.py`)

Follower-focused tests:

- append entries and apply only the committed prefix
- acknowledge only the extent carried in the request
- missing `prev_log_index` returns `conflict_index = last_index + 1`
- prefix term mismatch returns the first index of the conflicting term
- duplicate entries are idempotent
- conflicting suffix is truncated and replaced
- same `(index, term)` with a different command raises `InvariantViolation`
- overwriting a committed entry raises `InvariantViolation`
- receiving `leader_commit = 0` from a new leader never lowers local commit
- stale-term requests do not change leader or timer

Leader-focused tests:

- proposals do not commit without a majority
- single-node proposals commit and apply immediately
- empty commands are rejected without log mutation
- per-peer requests start at the correct `next_index`
- success responses advance `match_index`, `next_index`, and commit
- stale successes cannot regress replication state
- unknown senders and non-leader acknowledgments are ignored
- higher-term responses depose the leader
- conflict index, known conflict term, and unknown conflict term backtracking
- backtracking never moves below `match_index + 1`
- current-term majority rule keeps old-term entries uncommitted until a
  current-term entry reaches a majority

Cluster-focused tests:

- five ordered commands replicate to a healthy three-node cluster
- a lagging follower catches up after a short partition and heal
- duplicate client commands become distinct log entries

## 5. Partition Scenarios (`test_partitions.py`)

The partition suite is organized around observable safety and liveness
outcomes:

1. **Isolated leader cannot commit; majority elects a replacement.**
   The old leader appends a stale local entry. The majority elects a higher-term
   leader and commits its own entry. Both leaders exist in different terms.
   After healing, the stale entry is absent from every log and every applied
   history.

2. **Minority clique of two cannot commit.**
   In a five-node cluster, `{old leader, ally}` replicate two stale entries and
   remain at the old commit index. The three-node majority commits two real
   entries. After healing, the two stale entries are truncated and never
   applied.

3. **Exact majority can commit while two nodes are isolated.**
   The leader plus exactly two followers commit three commands. The isolated
   pair has empty logs and never applies those commands while disconnected.
   After healing, both catch up.

4. **Two-node cluster loses commit availability when split.**
   A two-node cluster requires both votes. With one node isolated, the leader's
   proposal cannot commit. After healing, the old-term proposal requires a
   current-term marker before it can commit, demonstrating the commit rule.

5. **Four-node cluster split 2-vs-2 has no quorum.**
   Neither group can elect a leader or commit. The old leader's blocked entry
   remains uncommitted. After healing, the entry replicates to all nodes but is
   still gated by the current-term rule; a marker entry commits the prefix.

6. **High-term isolated follower.**
   An isolated follower campaigns repeatedly and reaches a much higher term
   than the healthy leader. After healing, the cluster converges and the entry
   committed during isolation is preserved.

7. **Repeated leader isolation.**
   Three cycles isolate the current leader, elect a replacement, commit an entry
   on the rest, heal, and require full convergence. Every committed command is
   preserved in order through every cycle.

The helper `finish_old_term_backlog` shared by scenarios 4 and 5 explicitly
checks that:

- all nodes receive the old-term entry after healing
- `commit_index` and `applied_commands` remain at the pre-backlog prefix
- a current-term marker commits both the marker and the old-term entry

## 6. Safety and Stress Tests (`test_safety_and_fuzz.py`)

### 6.1 Deterministic Replay

`test_same_seed_and_operations_produce_identical_state` runs the same
partition/failover/heal scenario twice with seed `19`. It compares:

- the complete `Cluster.describe()` output, including network counters,
  topology, roles, terms, logs, commit indices, and leader replication maps
- a per-node `(term, commit_index, applied_commands)` snapshot

Any dependence on hash iteration, global randomness, wall-clock time, or
unstable message order would break this test.

### 6.2 Long Stale Branch

`test_long_stale_branch_is_removed_after_healing` puts eight stale entries on a
minority clique of two. The majority commits one real entry. After healing, all
nodes must converge to exactly the committed prefix and the stale branch must
disappear.

### 6.3 Minority Leader Cannot Disrupt While Partitioned

`test_isolated_minority_leader_cannot_disrupt_majority_until_heal` keeps the old
leader in a one-node group for 200 ticks while the four-node majority operates.
It asserts the old leader's term does not change, the replacement leader's term
does not change, and the old leader misses a majority-only commit. After
healing, reconciliation succeeds.

### 6.4 High-Term Candidate With Stale Log

`test_high_term_candidate_with_stale_log_never_wins` isolates a follower before
a command commits, lets the follower campaign to a much higher term, and heals
the network. It steps tick by tick and fails immediately if the stale node ever
becomes leader. A log-current node eventually wins and brings the stale node up
to date.

### 6.5 Large Catch-Up Batch

`test_large_batch_is_replicated_in_one_catch_up_after_heal` isolates one follower
of five, commits 20 commands on the majority, and checks that healing brings the
follower's log and applied history to all 20 commands.

### 6.6 Randomized Partition Fuzzing

`test_randomized_partitions_proposals_and_heals_preserve_safety` runs eight
deterministic cases:

```text
(size=3, seed=0), (size=3, seed=1)
(size=4, seed=0), (size=4, seed=1)
(size=5, seed=0), (size=5, seed=1), (size=5, seed=2)
(size=6, seed=0)
```

Each case performs 24 operation steps with an independent deterministic schedule
random generator:

- 20% choose: isolate a random node
- 22% choose: split all nodes into two random non-empty groups
- 18% choose: heal the network
- all steps: advance a random number of ticks
- if any leader exists, 70% chance to propose to a random current leader,
  including stale leaders in partitioned groups
- advance a few more ticks after proposals

After every step, the test checks:

- all local, election-safety, log-matching, and committed-agreement invariants
- every committed entry is present on a strict majority
- no node's term decreases
- no node's commit index decreases
- no node's applied history changes an existing prefix

At the end, the test heals the cluster, waits for one leader, appends a unique
final command, and requires every node to have:

- identical log entries
- the same commit index equal to the full log length
- identical applied history equal to the log commands
- a final command present in the leader's applied history

On any exception, the failure message includes the seed, size, and full
`Cluster.describe()` dump.

## 7. Review Pass and Edge-Case Additions

After the initial 104-test suite passed, the implementation and tests were
reviewed and refactored. The review added:

- **Exact network drop accounting:** split combined partition drops into
  `rejected_on_send` and `dropped_in_flight`, with conservation identities
  asserted in tests.
- **Raft reply helpers:** deduplicated `RequestVoteResponse` and
  `AppendEntriesResponse` construction in `node.py`.
- **Backtracking helper:** extracted `_next_index_after_rejection` and removed an
  unreachable equality branch.
- **Cluster invariant helpers:** split local, election-safety, log-matching,
  and committed-agreement checks into focused methods.
- **Log-term monotonicity invariant:** local checks now reject decreasing log
  terms as well as entries whose term exceeds `current_term`.
- **Test helper deduplication:** moved the old-term backlog verification into
  `finish_old_term_backlog` and added a typed replay snapshot helper.
- **Node validation edge cases:** invalid peers/timers, negative RPC time, and
  unknown payload types.
- **Election edge cases:** lower-term vote response ignored by a higher-term
  candidate; denied higher-term vote updates term without resetting the timer.
- **Replication edge cases:** empty proposals rejected; unknown response senders
  ignored; non-leader acknowledgments ignored.
- **Network edge cases:** replacing an existing partition topology and asserting
  both traffic conservation equations.
- **Log invariant edge case:** non-monotonic local log terms detected by
  `check_invariants`.
- **Harness edge case:** `replicate_many(())` is a no-op that does not advance
  time or start an election.

The final suite contains 115 passing tests.

## 8. Debugging a Failed Scenario

`SimulationTimeout` and many assertions include `Cluster.describe()`. A report
contains:

- current logical time
- active partition topology
- network counters and in-flight count
- each node's role, term, `voted_for`, known leader, commit index, applied index
- full log commands and log terms
- leader-only `next_index` and `match_index` maps

Typical diagnostic workflow:

1. Copy the failing seed and operation sequence into a focused reproduction.
2. Inspect `cluster.leaders()` to distinguish zero leaders from stale-leader
   split terms.
3. Compare `commit_index` and `applied_commands` to see whether a safety failure
   or only a commit-propagation delay occurred.
4. Compare `log_terms` across nodes to identify the first divergent term.
5. For a leadership issue, inspect leader `next_index`/`match_index` and network
   drop counters to see whether requests are blocked or acknowledgments are
   missing.
6. Call `cluster.check_invariants()` at every intermediate step to localize the
   first tick where a property fails.

For randomized failures, add the failing `(size, seed)` to the `cases` tuple in
`RandomizedSafetyTests`. The schedule generator is independent of the Raft node
random streams, so a copied seed reproduces the exact operation sequence.

## 9. Validation Boundaries

The suite focuses on protocol behavior and internal invariants. It does not
measure line or branch coverage because no coverage dependency is required.
There are no snapshot, persistence, membership-change, pre-vote, or real network
tests because those features are outside the current scope. Those omissions are
explicit in the README and in `docs/RAFT_EXPLAINED.md`.

Before finishing a change, run:

```bash
python3 -m compileall -q raft_sim tests examples
python3 -m unittest discover -s tests -q
python3 -m examples.partition_demo
```
