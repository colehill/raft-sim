# Raft Explained Through This Simulation

This document explains the Raft consensus algorithm as implemented by the
`raft_sim` package. It covers the state each server keeps, leader election, log
replication, the commit rule, the safety argument, partition behavior, and the
deterministic simulation model. The final sections map the implementation back
to the Raft paper's RPC rules and list the deliberate scope boundaries.

## 1. What Raft Solves

Raft is a protocol for replicating a deterministic state machine across a set
of servers. Clients submit commands to a leader. The leader appends each command
to its replicated log, copies the entry to followers, and eventually applies the
entry to the state machine once a majority has stored it. Every correct server
that applies committed entries applies the same command at the same log index.

The simulation focuses on the two core Raft mechanisms:

1. **Leader election** chooses one server to order client commands for a term.
2. **Log replication** copies and repairs logs so committed entries survive
   leader failures and network partitions.

Raft separates these concerns using a monotonically increasing integer called a
**term**. A term acts as a logical epoch. Each term has at most one elected
leader. Higher terms supersede lower terms, and a server that learns about a
higher term immediately steps down to follower.

## 2. Server State

Each `RaftNode` owns the following state.

| State | Scope | Meaning |
| --- | --- | --- |
| `current_term` | Persistent | Latest term the server has seen |
| `voted_for` | Persistent | Candidate that received this server's vote in `current_term`, or `None` |
| `log` | Persistent | One-based sequence of `(term, command)` entries |
| `role` | Volatile | `FOLLOWER`, `CANDIDATE`, or `LEADER` |
| `leader_id` | Volatile | Known leader, or `None` |
| `commit_index` | Volatile | Highest log index known to be committed |
| `last_applied` | Volatile | Highest log index applied to the state machine |
| `applied_entries` | Simulation state | Ordered history of applied entries |
| `next_index` | Leader only | Next index to send to each follower |
| `match_index` | Leader only | Highest index known to match each follower |
| `election_deadline` | Volatile timer | Tick at which a follower or candidate campaigns |
| `heartbeat_deadline` | Leader timer | Tick at which the leader sends its next heartbeat |

The real Raft paper keeps persistent state on stable storage before responding
to RPCs. This simulator keeps the state in memory and models the logical
behavior, not crash recovery or `fsync` ordering.

### Log Representation

`RaftLog` exposes one-based Raft indices while storing a zero-based Python list:

- Index `0` is a permanent sentinel representing the empty prefix. Its term is
  always `0`.
- Real entries occupy indices `1..last_index`.
- `LogEntry(term, command)` contains only a term and a string command. The
  index is implicit in the entry's position.
- `entries_from(start, end)` returns an inclusive range and supports
  `start == last_index + 1` as an empty suffix for heartbeats.

Keeping the index outside the entry guarantees that an entry cannot claim a
different position from where it actually resides in the log.

## 3. Roles, Terms, and Timers

Every server starts as a follower in term `0` with an empty log. The primary
role transitions are:

```text
                    election timeout
      +------------------------------------------------+
      |                                                v
  Follower                                        Candidate
      ^                                                |
      | higher term, same-term AppendEntries,          | strict majority of votes
      | or higher-term response                        v
      +--------------------------------------------- Leader
```

Additional transitions are important:

- A candidate that receives a valid `AppendEntries` from a leader in the same
  term becomes a follower. This covers a losing candidate in a split election
  that had voted for itself before another candidate won.
- A leader that receives any RPC or RPC response containing a higher term
  immediately steps down to follower.
- A leader does not run an election timer. It sends heartbeats at
  `heartbeat_interval` ticks so followers keep resetting their election timers.
- A follower or candidate picks a new randomized deadline in
  `election_timeout_range` every time it starts an election, grants a vote, or
  accepts a valid leader heartbeat.

Timers are not stored as wall-clock deadlines. `tick(now)` compares logical tick
`now` against integer deadlines such as `election_deadline`.

### Why Randomized Timeouts Matter

If all followers time out at exactly the same tick, all can become candidates
and split the vote. They then retry at the same time and can split again.
Choosing an independent deadline from a seeded `random.Random` makes one
candidate likely to reach a majority first. Each node receives a separate
deterministic random stream from the cluster's master seed.

## 4. Leader Election

### 4.1 Starting an Election

When a follower or candidate reaches `election_deadline`, `start_election(now)`
performs these steps:

1. Increment `current_term`.
2. Set `role = CANDIDATE`.
3. Vote for itself: `voted_for = self.id`.
4. Clear `leader_id` and count its own vote.
5. Reset the election deadline to `now + random_timeout`.
6. Send a `RequestVoteRequest` to every peer containing:
   - `term = current_term`
   - `last_log_index = log.last_index`
   - `last_log_term = log.last_term`

If the cluster has one voting node, its own vote is already a strict majority,
so it becomes leader immediately and emits no network messages.

### 4.2 Handling `RequestVoteRequest`

`RaftNode._handle_request_vote_request` applies the receiver rules in this
order:

1. **Stale term:** if `request.term < current_term`, deny the vote and reply
   with `current_term`.
2. **Higher term:** if `request.term > current_term`, step down to follower,
   adopt the new term, and clear `voted_for`. The election timer is not reset
   yet because this candidate has not earned a vote.
3. **One vote per term:** the server may vote only if `voted_for` is `None` or
   already equals the candidate. Repeated requests from the same candidate are
   granted again, which is safe and makes retries idempotent.
4. **Log freshness:** the candidate's log position `(last_log_term,
   last_log_index)` must be lexicographically greater than or equal to the
   receiver's `(log.last_term, log.last_index)`.
5. **Grant:** set `voted_for = candidate`, reset the election deadline, and
   reply `vote_granted = True`.

The up-to-date comparison is a tuple comparison for a reason. A candidate with a
higher last entry term is more up-to-date even if its log is shorter. Only when
the last terms are equal does the last index decide. This rule is central to
Leader Completeness: a server that has a newer-term entry cannot vote for a
candidate whose log ends in an older term.

Granting a vote resets the receiver's election timer. This matches the Raft
rule that a server does not campaign if it has just participated in a viable
election.

### 4.3 Handling `RequestVoteResponse`

A candidate processes vote responses as follows:

- A response with a higher term makes the candidate step down immediately.
- A response from a lower term is ignored.
- A denied vote is ignored.
- A grant from an unknown node is ignored; only configured peers can contribute
  to a majority.
- A grant from a peer adds that peer to the vote set. Duplicate grants are
  naturally idempotent because the set cannot grow twice.
- When the vote set reaches `cluster_size // 2 + 1`, the candidate becomes
  leader.

### 4.4 Becoming Leader

`_become_leader(now)` initializes leader-only volatile state:

- `leader_id = self.id`
- `next_index[peer] = log.last_index + 1`
- `match_index[peer] = 0`
- `heartbeat_deadline = now + heartbeat_interval`

It immediately sends an empty `AppendEntries` heartbeat to every peer. The
leader does not append a hidden no-op entry; the consequences of that choice
are described in Section 8.5.

### 4.5 Why Two Leaders Cannot Share a Term

A strict majority of a cluster must intersect every other strict majority:
two subsets larger than `N / 2` cannot be disjoint. A server votes at most once
per term because `voted_for` changes only once in a term and only resets when
the term increases. Therefore two different candidates cannot both collect a
majority in the same term.

This is the **Election Safety** property. The cluster invariant checker verifies
directly that no two nodes simultaneously report themselves as leader in the
same term.

## 5. Log Replication

### 5.1 Leader Replication State

For each follower, the leader tracks two indices:

- `next_index[peer]`: the next log index the leader intends to send.
- `match_index[peer]`: the highest index confirmed to match on that follower.

The leader always counts itself as matching its own last log index. A strict
majority includes the leader plus enough followers to exceed half of the
cluster.

When building `AppendEntriesRequest` for a peer, `_append_entries_for` uses:

- `prev_log_index = next_index[peer] - 1`
- `prev_log_term = log.term_at(prev_log_index)`
- `entries = log.entries_from(next_index[peer])` through the leader's end
- `leader_commit = commit_index`

Sending the entire missing suffix means a recovered follower can catch up in a
single round instead of receiving one entry per heartbeat.

### 5.2 Receiver Log Consistency Check

When a follower receives `AppendEntriesRequest`, it first checks the term:

- A request from an older term is rejected without changing the election timer.
- A higher-term request forces any follower, candidate, or leader to step down.
- A valid request in the current term records `request.sender` as `leader_id`
  and resets the election deadline.

The receiver then checks whether its log matches the prefix immediately before
the incoming entries:

1. If `prev_log_index > log.last_index`, the follower is missing entries. It
   replies with `success = False` and
   `conflict_index = log.last_index + 1`.
2. If the follower has an entry at `prev_log_index` but its term differs from
   `prev_log_term`, the follower replies with:
   - `conflict_term = log.term_at(prev_log_index)`
   - `conflict_index = first index in the follower's log with conflict_term`
3. If the prefix matches, the follower processes the entries in order.

The prefix check is the inductive mechanism behind **Log Matching**: agreeing
on the immediately preceding `(index, term)` guarantees the entire prefix
already agrees.

### 5.3 Appending, Duplicates, and Conflict Truncation

For each incoming entry at index `idx = prev_log_index + offset`:

- If `idx` is beyond the follower's last index, append the entry.
- If an entry already exists at `idx` with the same term, it must also have the
  same command. The simulator checks this and raises `InvariantViolation` if a
  protocol bug ever creates two different commands for the same `(index,
  term)`. Otherwise the existing entry is kept and the RPC remains idempotent.
- If the existing entry has a different term, it is uncommitted suffix that
  conflicts with the leader. The follower truncates its log from `idx` onward
  and appends the incoming entry. Truncation removes the old suffix in one
  operation; any later incoming entries are then appended in order.
- If `idx <= commit_index`, the follower refuses to truncate. A correct Raft
  leader can never ask a follower to overwrite a committed entry, because
  Leader Completeness guarantees that every future leader contains all
  committed entries. Reaching this branch is therefore an implementation-bug
  detector.

After processing entries, the follower computes:

- `matched_through = prev_log_index + len(entries)`
- `new_commit = min(leader_commit, matched_through)`

If `new_commit` is greater than the local `commit_index`, the follower advances
its commit index and applies every newly committed entry in index order. The
`min` prevents a follower from committing beyond the prefix the leader has
actually confirmed in this request. Commit indices never decrease, even if a
newly elected leader starts with `leader_commit = 0` and sends a heartbeat
before it has learned its predecessor's commit progress.

The successful response reports `match_index = matched_through`. Reporting the
extent of the request, rather than the follower's potentially longer log, keeps
the leader's knowledge conservative when the follower has extra uncommitted
entries beyond the leader's log.

### 5.4 Leader Responses and Conflict Backtracking

On `AppendEntriesResponse`, a leader ignores lower-term, non-success stale
state, or unknown-sender responses. A higher term forces it to step down.

For a successful response:

- `match_index[peer]` becomes the maximum of its old value and the reported
  match index, clamped to the leader's last index.
- `next_index[peer]` becomes at least `match_index[peer] + 1`.
- The leader re-evaluates its commit index.

For a failed response, the leader must find an earlier prefix that the follower
can match. Naively decrementing `next_index` by one per round can require many
round-trip times for long divergent logs. This implementation uses the
follower's conflict hints in `_next_index_after_rejection`:

- Start with `old_next - 1`.
- If the follower reported a `conflict_term` and the leader has that term in
  its log, jump to one past the leader's last entry with that term.
- If the leader does not have that term, use the follower's `conflict_index`.
- If only `conflict_index` is present, use it directly.
- Clamp the result so it never goes below `match_index[peer] + 1`, never below
  index `1`, and always decreases from `old_next`.

The leader immediately sends a new `AppendEntries` from the corrected
`next_index`, so recovery from a gap takes one round trip per distinct
conflicting term rather than one round trip per entry.

### 5.5 The Commit Rule

After processing acknowledgments, a leader computes the highest index stored on
a strict majority:

```text
replicated = sorted([leader.last_index] + match_index.values(), descending=True)
candidate = replicated[majority - 1]
```

The leader commits `candidate` only if both conditions hold:

1. `candidate > commit_index`
2. `log.term_at(candidate) == current_term`

The second condition is essential. A leader must not commit an entry from an
earlier term merely because that old entry is stored on a majority. A server
from an older term may also be stored on a majority in some history, so counting
replicas alone could commit an entry that a future leader in a higher term does
not contain. The Raft paper's Figure 8 demonstrates this hazard.

The standard solution is:

- Commit only entries from the leader's current term by counting replicas.
- All earlier entries in the leader's log commit together with that
  current-term entry because they form its prefix.
- If no current-term client entry exists, an old uncommitted entry waits until a
  current-term entry is appended and committed.

In this simulator, `_advance_commit_index` implements this rule directly. A
four-node partition test exercises the interesting consequence: after healing,
an old-term entry can be present on all four nodes while `commit_index` remains
unchanged. Appending one current-term marker commits both the marker and the
older prefix.

### 5.6 Applying Committed Entries

`_apply_committed` loops while `last_applied < commit_index`. For each next
index it copies the entry's index, term, and command into `applied_entries` and
increments `last_applied`. Because the log and commit index never move
backwards, an entry is applied at most once and in strictly increasing index
order.

The simulation state machine is intentionally just an ordered command history.
Any deterministic state machine could be plugged into this step.

## 6. Worked Scenarios

### 6.1 Healthy Election and Replication

Consider five nodes `A..E` with election timeouts in `[20, 40]` and heartbeat
interval `5`:

1. Every node starts as follower in term `0` with a random deadline.
2. The first node to reach its deadline increments to term `1`, votes for
   itself, and sends `RequestVote` to the other four nodes.
3. Nodes that have not voted and whose logs are no newer grant the vote and
   reset their own timers. The candidate reaches three votes including its own,
   becomes leader, and sends heartbeats.
4. A client command calls `propose` on the leader. The leader appends entry
   `(term=1, command)` at index `1` and sends `AppendEntries` with
   `prev_log_index=0`, `prev_log_term=0`, and the entry.
5. The first follower to acknowledge gives the leader a majority (leader plus
   one follower in a three-node cluster; leader plus two followers in a
   five-node cluster). The leader commits index `1` and applies it.
6. Subsequent heartbeats carry the updated `leader_commit`, so all followers
   apply index `1` and converge.

### 6.2 Isolated Leader and Stale Uncommitted Entry

Use the scenario from `examples/partition_demo.py`:

1. The healthy five-node cluster elects `D` in term `1`.
2. Command `set x=1` commits at index `1` on all nodes.
3. Node `D` is isolated. The network topology becomes
   `((A, B, C, E), (D,))`.
4. `D` still believes it is leader. A client sends a stale command to `D`, and
   `D` appends it at index `2` in term `1`. With only its own acknowledgment,
   `D` cannot advance `commit_index` beyond `1`.
5. The four-node majority times out and elects a new leader in a higher term.
   Its log is `(set x=1)` because that was committed before the partition.
6. The new leader appends `set y=2` at index `2` in the new term. Three nodes
   store it, so it commits and is applied across the majority.
7. At this point there are two nodes with `role=LEADER`, but they are in
   different terms. This is legal: a stale leader cut off from the majority has
   not yet learned about the higher term. Election Safety only forbids two
   leaders in the same term.
8. The network heals. The new leader sends `AppendEntries` with its higher term
   to `D`. `D` steps down, finds the prefix through index `1`, sees that its
   index `2` has an older term, truncates the stale suffix, and appends
   `set y=2`. Any response from `D` with an older term is ignored by the new
   leader.
9. The cluster has one leader and all nodes apply `(set x=1, set y=2)`.
   `stale-write-from-isolated-leader` was never committed or applied.

### 6.3 Minority Clique With Several Stale Entries

With five nodes, a partition of `{A, B}` versus `{C, D, E}` leaves the first
group with only two votes and the second group with a majority of three.

If `A` is the old leader, it can replicate several uncommitted entries to `B`,
so both nodes in the minority contain a long stale suffix. `C, D, E` elect a
new leader and commit their own entries. After healing, the new leader's
`AppendEntries` causes the minority to truncate the entire conflicting suffix
at the first mismatching index. Only the majority leader's committed history is
applied.

The `test_long_stale_branch_is_removed_after_healing` test reproduces this with
eight stale entries in the minority.

### 6.4 Conflict Hints on a Gap

Suppose the leader has entries at indices `1..8` and believes a follower's
`next_index` is `9`. The follower has only indices `1..3`:

1. Leader sends `prev_log_index=8`. Follower's last index is `3`, so it replies
   `success=False, conflict_index=4`.
2. Leader sets `next_index = max(1, match_index + 1, min(8, 4)) = 4` and
   immediately retries with `prev_log_index=3`.
3. Follower matches prefix `3` and receives all entries `4..8` in one request.

If the follower instead has a conflicting suffix beginning at index `4` with
term `2`, it reports `conflict_term=2, conflict_index=4`. If the leader's last
term-2 entry is at index `6`, the leader retries with `prev_log_index=6` and
skips directly past all entries of that conflicting term.

## 7. Safety Invariants

Raft's five core safety properties are listed below with the concrete mechanism
and checks used in this project.

### 7.1 Election Safety

**Property:** at most one leader can be elected in a given term.

**Mechanism:** a server casts at most one vote per term; two strict majorities
must intersect; a candidate needs a strict majority.

**Checks:** `RaftNode.check_invariants` verifies candidate self-votes and
leader state. `Cluster._check_election_safety` scans roles and rejects two
leaders sharing a term. Randomized tests check the same invariant after every
sampled operation.

### 7.2 Leader Append-Only

**Property:** a leader never overwrites or deletes entries in its own log.

**Mechanism:** a node becomes a leader with `next_index = last_index + 1` for
every follower. It can only append in `propose`; follower truncation occurs
only in `_handle_append_entries_request`. A leader that discovers a higher term
steps down before any possible truncation.

**Checks:** leader-only tests inspect append behavior, and the fuzz suite
verifies node-local term, commit, and applied progress never regresses.

### 7.3 Log Matching

**Property:** if two logs contain an entry with the same index and term, then
the logs are identical in all preceding indices.

**Mechanism:** the receiver compares `(prev_log_index, prev_log_term)` before
appending and truncates any conflicting suffix from the first mismatching
index. The simulator also rejects an impossible same-index/same-term entry with
a different command.

**Checks:** `Cluster._check_log_matching` compares every node pair. If two logs
share the same term at an index, their entire prefix through that index must be
identical. The test suite includes a synthetic violation to prove the checker
detects it.

### 7.4 Leader Completeness

**Property:** if an entry is committed in a term, every leader elected in a
later term contains that entry.

**Mechanism:** voters reject candidates whose `(last_log_term, last_log_index)`
is behind their own. Any committed entry is stored on a majority. A new
candidate needs votes from a majority, so it must receive at least one vote
from a node that stored the committed entry. That voter rejects any candidate
whose log does not reach at least that entry's position; combined with Log
Matching, the winning candidate must contain the committed prefix.

**Checks:** partition failover, repeated leader isolation, high-term stale
candidate, and randomized tests verify committed history is never lost.

### 7.5 State Machine Safety

**Property:** if a server applies an entry at index `i`, every server applies
the same command at index `i`; committed entries never change.

**Mechanism:** `commit_index` only advances after majority replication and only
for current-term entries; followers never truncate committed entries; entries
are applied strictly in index order.

**Checks:** `RaftNode.check_invariants` verifies `last_applied <= commit_index`
and that `applied_entries` matches the log prefix exactly.
`Cluster._check_committed_agreement` rejects any two nodes with different
entries at indices both have committed. The fuzz suite additionally verifies
that every committed entry is still present on at least a strict majority and
that apply history never changes its prefix.

## 8. Partitions, Liveness, and Deliberate Tradeoffs

### 8.1 Safety Versus Liveness

Raft always prioritizes safety. Under a partition:

- A group containing a strict majority can elect a leader and commit entries.
- A minority group cannot elect a leader and cannot commit new entries.
- A stale leader isolated in a minority retains its `role=LEADER` locally until
  it hears from a higher term. It can accept local proposals and append them,
  but those entries remain uncommitted and may later be truncated.
- If no group contains a majority, the cluster is temporarily unavailable for
  commits. Availability returns when connectivity is restored or enough nodes
  rejoin one group.

`Cluster.leader_id()` returns `None` if there are zero leaders or multiple
leaders. Tests that expect a specific connected group to make progress use
`cluster.wait_for_leader(among=group)`. The separate `cluster.leaders()` method
returns every node currently claiming leadership so stale leaders are visible.

### 8.2 Healing and Convergence

When a partition heals, the highest-term leader's heartbeats reach stale nodes.
The stale leader steps down, and followers with shorter or conflicting logs
receive `AppendEntries`. Conflict hints and full-suffix replication repair the
logs. Once a majority has the new leader's log, current-term entries commit and
followers learn the new commit index from subsequent heartbeats.

### 8.3 Stale Nodes Without Pre-Vote

This simulator does not implement pre-vote. An isolated follower or minority
node can repeatedly time out, increment its term, and fail to collect votes. Its
term may become much larger than the healthy majority's term.

After healing, that node's high-term `RequestVote` can make the healthy leader
step down. It cannot win the election if its log is stale, because voters apply
the up-to-date check. A log-current node then starts a new election at an even
higher term and restores progress. Safety is preserved; availability and
leadership stability suffer until convergence.

The `test_stale_isolated_follower_with_higher_term_eventually_catches_up` and
`test_high_term_candidate_with_stale_log_never_wins` tests cover this behavior.
Pre-vote would reduce these term bumps and is a natural extension.

### 8.4 Partitions Are Symmetric

`Network` models partitions as disjoint groups, not one-way message filters.
`is_connected(a, b)` is symmetric, so a partition blocks requests and responses
in both directions. This is a limitation relative to arbitrary asymmetric link
faults, but it models the common failure where a cluster splits into isolated
components.

Connectivity is evaluated at two moments:

1. When `send` is attempted, a disconnected route is rejected immediately.
2. When an accepted in-flight message becomes due, a route that is disconnected
   at delivery time is dropped.

If a queued message becomes due after healing, it can deliver normally. This is
documented and tested explicitly.

### 8.5 No Automatic No-Op Entry

Some Raft implementations append a hidden no-op command when a node becomes
leader. The no-op is committed in the new term and therefore also commits every
earlier entry in the leader's log. This improves availability of previously
replicated but uncommitted entries.

This project leaves the no-op out because the core Raft rules do not require
one, and omitting it makes the current-term commit restriction directly visible
in tests. The tradeoff is that an old-term entry replicated after healing stays
uncommitted until a client appends a current-term command. Both partition tests
that heal an old-term backlog explicitly assert this behavior and then commit a
marker entry.

### 8.6 Timing Assumptions

For a healthy cluster to remain stable:

- `heartbeat_interval` must be smaller than the minimum election timeout.
- Message delay plus tick scheduling must allow heartbeats to arrive before
  followers time out.
- Election timeouts should be randomized over a range wide enough to break
  repeated split votes quickly.

The implementation does not enforce `heartbeat_interval < minimum timeout`; a
test can deliberately configure an unstable timing regime. The default cluster
uses heartbeat `5` and timeout range `[15, 30]`.

## 9. Deterministic Simulation Model

### 9.1 Logical Time

`Cluster.now` is a non-negative integer tick. `Cluster.advance(ticks)` advances
one tick at a time. Before each tick, `Network.now` is synchronized to the new
tick. No node, network, or test helper reads the system clock.

### 9.2 Tick Ordering

At each tick `t`:

1. `network.advance_to(t)` removes every message with `deliver_at <= t` in
   ascending `(deliver_at, sequence)` order and drops unreachable messages.
2. Each returned `Delivery` is passed to the destination node's
   `handle_message(message, now=t)`. Replies are routed through the network and
   receive delivery times at least `t + rpc_delay`.
3. Nodes run `tick(t)` in sorted node-id order. Election starts, heartbeats,
   and pending replication messages are routed with the same delivery rule.

Because `rpc_delay >= 1`, a message sent while processing tick `t` cannot be
delivered during tick `t`. This gives a clear causal boundary and prevents an
unbounded in-tick message loop.

### 9.3 Deterministic Randomness

`Cluster` seeds one master `random.Random(seed)`. It generates one 64-bit seed
per node in sorted node-id order. Each node uses its own generator only to pick
election timeouts. The network sequence number is a deterministic counter. As a
result, running the same operations with the same seed produces identical logs,
roles, timers, message counts, and `describe()` output.

The deterministic replay test runs an identical partition scenario twice and
compares both the full diagnostic report and a per-node progress snapshot.

### 9.4 Network Traffic Counters

`NetworkStats` reports:

- `attempted`: calls to `send`
- `accepted`: messages admitted to the in-flight queue
- `delivered`: messages returned as reachable deliveries
- `rejected_on_send`: sends blocked immediately by a partition
- `dropped_in_flight`: accepted messages blocked when they became due
- `in_flight`: accepted messages still queued at snapshot time
- `dropped_by_partition`: convenience sum of both drop counters

Two conservation identities always hold:

```text
attempted = accepted + rejected_on_send
accepted  = delivered + dropped_in_flight + in_flight
```

Tests assert both the individual counters and these identities.

## 10. Mapping to the Raft Paper's Rules

The implementation follows the RPC and server rules summarized in Figure 2 of
the Raft paper. The table below maps each rule to the code that implements it.

| Raft rule | Implementation |
| --- | --- |
| All servers: persistent state updated before responding | `current_term`, `voted_for`, and `log` are updated synchronously in message handlers |
| All servers: election timeout starts election | `RaftNode.tick` calls `start_election` when `now >= election_deadline` |
| Convert to follower when RPC or response has higher term | `_step_down` in response and request handlers |
| Candidate increments term, votes self, requests votes | `start_election` |
| Vote only for one candidate per term | `voted_for` check in `_handle_request_vote_request` |
| Grant vote only when candidate log is at least as up-to-date | Tuple comparison in `_handle_request_vote_request` |
| Candidate becomes leader on majority votes | `_handle_request_vote_response` plus `_become_leader` |
| Leader initializes `nextIndex` and `matchIndex` | `_become_leader` |
| Leader sends heartbeats and replicates entries | `tick`, `propose`, `broadcast_append_entries` |
| Leader stores highest index replicated on a majority | `_advance_commit_index` |
| Leader commits only current-term entries by counting replicas | Current-term check in `_advance_commit_index` |
| AppendEntries: reject stale term | `_handle_append_entries_request` |
| AppendEntries: reset election timer on valid leader | `_step_down` with `reset_deadline=True` |
| AppendEntries: reject missing or mismatched previous entry | Prefix consistency branches returning conflict hints |
| AppendEntries: append new entries and overwrite conflicts | Entry loop and `RaftLog.truncate_from` |
| AppendEntries: advance commit to `min(leaderCommit, last new entry)` | `matched_through` and `new_commit` |
| AppendEntries response: backtrack on mismatch | `_next_index_after_rejection` using hints |
| AppendEntries response: advance `matchIndex` and `nextIndex` on success | `_handle_append_entries_response` |
| Apply committed entries in order | `_apply_committed` |

One deliberate refinement is that the follower detects an impossible
same-index/same-term/different-command condition and a committed-entry overwrite
attempt, raising `InvariantViolation` instead of silently accepting them. In a
correct execution those branches are unreachable.

## 11. Complexity

Let `N` be the number of servers, `L` the log length, and `K` the number of
entries carried in one `AppendEntries` request.

- Starting an election sends `O(N)` messages and handles `O(N)` votes.
- A heartbeat sends `O(N)` `AppendEntries` messages; when a follower is behind,
  the request payload is `O(K)` and can be `O(L)` for a full catch-up.
- A follower consistency check scans `O(K)` entries. A conflicting truncation
  removes a suffix in up to `O(L)` work in the Python list implementation.
- A leader processes one acknowledgment in `O(N log N)` because it sorts the
  per-node match indices before selecting the majority index. This could be
  replaced by linear-time selection or a maintained order-statistic structure.
- Conflict backtracking can run multiple rounds, but each retry jumps by term or
  a known conflict index instead of decrementing one entry at a time. Without
  snapshots, worst-case repair rounds are still `O(L)`.
- Applying entries is `O(number of newly committed entries)`.
- `Cluster.check_invariants` is a test and diagnostic aid. Pairwise log matching
  uses prefix comparisons and is `O(N^2 L^2)` in the worst case; it is not on the
  normal per-tick execution path.
- Memory usage is `O(NL)` for node logs plus queued messages. The default
  network delay and heartbeat traffic keep the in-flight queue bounded for
  normal scenarios.

## 12. Scope and Extension Points

The simulator implements the core Raft protocol but intentionally omits several
production features:

- **Snapshots and compaction:** the log grows without bound. Adding snapshots
  would introduce `InstallSnapshot`, `last_included_index`, and
  `last_included_term` while preserving the same `next_index`/`match_index`
  repair logic.
- **Persistence:** state lives in memory. A durable node would write
  `current_term`, `voted_for`, and log or snapshot before acknowledging RPCs.
- **Pre-vote:** stale isolated nodes can inflate terms. A pre-vote round would
  test whether a candidate could win before incrementing its real term.
- **Leader no-op:** not appended on election, as discussed in Section 8.5.
- **Membership changes:** the voting set is fixed at cluster construction. Joint
  consensus and configuration entries are not modeled.
- **Linearizable reads:** there is no ReadIndex, read lease, or barrier read.
  Only log entries are applied.
- **Client deduplication:** proposing the same command twice creates two log
  entries. A client session table would be needed for exactly-once semantics.
- **General network faults:** transports have fixed delay and partitions only.
  The `Network` class can be extended with deterministic drop, duplication, and
  variable-delay policies without changing `RaftNode`.

## 13. Glossary

- **Term:** monotonically increasing logical epoch. At most one leader exists in
  a term.
- **Strict majority or quorum:** more than half of the voting nodes, computed as
  `N // 2 + 1`.
- **Commit index:** highest log index known to be safely replicated on a
  majority and therefore permanent.
- **Applied index:** highest committed index executed by the local state
  machine.
- **`next_index`:** per-follower cursor used by a leader to decide what suffix
  to send next.
- **`match_index`:** per-follower high-water mark acknowledged by the follower.
- **Conflict hint:** `conflict_index` and `conflict_term` returned by a follower
  to help a leader jump over a divergent suffix.
- **Stale leader:** a node that still believes it is leader in an older term
  because a partition prevents it from seeing the newer term.
- **Split brain:** a misconception that two leaders can act in the same term.
  Raft prevents same-term split brain. Two leaders may temporarily exist in
  different terms during a partition, but only the majority-backed leader can
  commit.
- **Invariant violation:** an internal simulation assertion failure indicating a
  protocol or implementation bug, not an expected distributed failure.
