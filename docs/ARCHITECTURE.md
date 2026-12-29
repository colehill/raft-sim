# Architecture and Design

This document describes how the Raft simulation is organized, how state moves
through the system, which module enforces each invariant, and where the code
can be extended safely.

## 1. Design Goals

The project is built around five goals:

1. **Protocol clarity.** Election and replication rules should be directly
   readable in a small set of well-named methods.
2. **Determinism.** A seed plus an operation sequence must always reproduce the
   same roles, terms, logs, message ordering, and diagnostic output.
3. **Testability without infrastructure.** No sockets, threads, event loops,
   wall-clock timers, or external test frameworks are required.
4. **Partitions as a first-class operation.** Tests should be able to split,
   isolate, and heal nodes without monkey-patching transport internals.
5. **Explicit invariants.** Safety checks should reject invalid protocol state
   early and produce diagnostic dumps suitable for failed-test messages.

Non-goals include production persistence, snapshots, real networking, cluster
membership changes, and performance optimization of large logs. Those choices
keep the protocol core compact while leaving clear extension seams.

## 2. Component Map

```text
                         +----------------+
                         |   errors.py    |
                         +--------+-------+
                                  |
                +-----------------+------------------+
                |                                    |
        +-------v-------+                    +-------v-------+
        |  messages.py  |                    |  network.py   |
        +---+-------+---+                    +-------+-------+
            |       |                                  |
            |       +----------------+                 |
            v                        v                 |
        +-------+              +-----------+            |
        | log.py |------------->|  node.py  |            |
        +-------+              +-----+-----+            |
                                     |                  |
                                     +--------+---------+
                                              |
                                       +------v------+
                                       | cluster.py  |
                                       +-------------+
```

`cluster.py` is the composition root. It constructs `RaftNode` instances and a
`Network`, connects node output to network input, and drives logical time.
Nothing below `cluster.py` reads a global clock or spawns work.

## 3. Module Responsibilities

### `raft_sim/errors.py`

Defines the simulation exception hierarchy:

- `RaftError`: base type.
- `NotLeaderError`: client operation targeted a non-leader; retains `node_id`
  and optional `leader_id`.
- `SimulationTimeout`: bounded cluster wait expired.
- `NetworkTopologyError`: invalid node, group, partition, or send endpoint.
- `ProtocolError`: routed envelope is internally inconsistent.
- `InvariantViolation`: internal safety check failed.

Expected distributed behavior, such as a stale leader failing to commit or a
partition dropping messages, uses return values and normal control flow rather
than exceptions. `InvariantViolation` is reserved for states that a correct
Raft execution cannot reach.

### `raft_sim/messages.py`

Defines frozen, slotted dataclasses for all wire payloads:

- `LogEntry`
- `RequestVoteRequest` and `RequestVoteResponse`
- `AppendEntriesRequest` and `AppendEntriesResponse`
- `ProposalReceipt`

Every payload validates basic structural constraints in `__post_init__`:
non-empty ids and commands, positive terms, non-negative indices, valid
empty-prefix sentinel combinations, nondecreasing log-entry terms, and entries
whose term does not exceed the RPC term. Immutability prevents a routed
message from being mutated after it is queued or recorded.

`Message` is the union of the four RPC payload types. `Outgoing`, defined in
`node.py`, is `tuple[destination_id, Message]`.

### `raft_sim/log.py`

`RaftLog` is a one-based, index-addressed sequence with the operations Raft
needs:

- term and entry lookup, including sentinel index `0`
- bounded and unbounded suffix extraction
- append and append-many
- suffix truncation
- prefix term matching
- first/last index lookup for a term, used by conflict hints

`AppliedEntry` records the index, term, and command copied to the state machine
when a log entry commits. `RaftLog` intentionally does not know about commit
indices, roles, or timers.

### `raft_sim/node.py`

`RaftNode` owns all protocol state and implements the complete Raft state
machine. Its public surface falls into four groups:

- **Construction and inspection:** `id`, `peers`, `cluster_size`, `majority`,
  `role`, `current_term`, `log`, `commit_index`, `applied_commands`, timer
  deadline properties, and leader replication maps.
- **Client action:** `propose(command)` appends to a leader log and returns a
  `ProposalReceipt`.
- **Simulation driver:** `tick(now)`, `start_election(now)`, and
  `broadcast_append_entries()`.
- **Message interface:** `handle_message(message, now)` dispatches the four RPC
  payload types and returns a list of outgoing envelopes.
- **Validation:** `check_invariants()` checks local node and log invariants.

`Role` is a string enum with `FOLLOWER`, `CANDIDATE`, and `LEADER` values.

The node has no reference to `Cluster`, `Network`, other `RaftNode` objects, or
wall-clock time. Every input is an explicit argument, and every output is
returned to the caller. This makes node behavior testable with direct RPC
injection and prevents hidden cross-node mutation.

### `raft_sim/network.py`

`Network` is a deterministic priority queue with partition awareness:

- `send(sender, receiver, message)` validates endpoints and either rejects the
  send immediately or enqueues it at `now + rpc_delay`.
- `advance_to(now)` advances network time, pops all due messages in
  `(deliver_at, sequence)` order, checks current reachability, and returns
  `Delivery` objects for reachable messages.
- `set_partition(*groups)` replaces the topology with disjoint connectivity
  groups. Unlisted nodes are isolated.
- `isolate(node_id)` creates `{node}` and `all_other_nodes` groups.
- `heal()` clears all partition restrictions.
- `is_connected(first, second)` reports current symmetric reachability.
- `partitions` and `topology` expose immutable topology views.
- `stats` returns a `NetworkStats` snapshot with exact traffic conservation.

`Delivery` carries the scheduled time, sequence number, envelope endpoints, and
payload. `NetworkStats` separates immediate send rejections from in-flight
drops so tests can distinguish both partition failure modes.

### `raft_sim/cluster.py`

`Cluster` is the public simulation harness:

- **Construction:** sorts node ids, validates configuration, derives one seeded
  random stream per node, constructs nodes and the network, and stores logical
  time.
- **Time and delivery:** `advance(ticks)` runs message delivery followed by
  node timer ticks for each logical tick.
- **Topology control:** `partition`, `isolate`, and `heal` delegate to the
  network.
- **Observation:** `leaders`, `leader_id`, `node`, `applied_commands`,
  `network_stats`, `now`, and `describe`.
- **Waiting:** `advance_until` and `wait_for_leader` provide bounded waits with
  diagnostic timeout messages.
- **Client helpers:** `propose`, `replicate`, and `replicate_many`.
- **Safety checking:** `check_invariants` validates all local invariants plus
  election safety, log matching, and committed-entry agreement across nodes.

## 4. Tick Execution Flow

`Cluster.advance(1)` performs the following sequence at tick `t`:

```text
1. t = cluster.now + 1
2. deliveries = network.advance_to(t)
3. for delivery in deliveries:
       node = nodes[delivery.receiver]
       outgoing = node.handle_message(delivery.message, now=t)
       route each (destination, payload) through network.send(...)
4. for node_id in sorted(node_ids):
       outgoing = nodes[node_id].tick(t)
       route each (destination, payload) through network.send(...)
5. cluster.now == t
```

Important consequences:

- Message delivery at tick `t` happens before node timers at tick `t`. A vote
  request or heartbeat that arrives exactly when an election timeout is due can
  prevent that election.
- Node timer order is the sorted node-id order. Because messages sent during a
  tick are delivered no earlier than `t + 1`, this ordering affects only which
  message receives the next network sequence number when several nodes emit in
  the same tick; it does not create same-tick causal chains.
- If a node sends during message handling, the reply is scheduled for at least
  `t + rpc_delay`. RPC latency is therefore visible in the virtual clock.
- Partition checks occur in `Network.send` and again in `Network.advance_to`.
  A message queued before a partition is dropped when it becomes due during the
  partition.

`Cluster._send_outgoing` verifies that every payload's `sender` field matches
the node being routed. A mismatch raises `InvariantViolation`, catching
envelope-routing bugs before they can corrupt remote state.

## 5. State Ownership and Mutation Rules

| State | Owner | Mutated by |
| --- | --- | --- |
| `current_term`, `voted_for`, `role`, `leader_id` | `RaftNode` | Request handlers, vote responses, `start_election`, `tick` |
| `log` | `RaftNode` / `RaftLog` | `propose` on a leader, `AppendEntries` handler on a follower |
| `commit_index`, `last_applied`, `applied_entries` | `RaftNode` | `_advance_commit_index`, `_apply_committed` |
| `next_index`, `match_index` | Leader `RaftNode` | `_become_leader`, replication acknowledgments |
| Election and heartbeat deadlines | `RaftNode` | `_reset_election_deadline`, `tick`, `_become_leader`, `_step_down` |
| Partition groups | `Network` | `set_partition`, `isolate`, `heal` |
| Logical time | `Cluster` and `Network` | `Cluster.advance`, `Network.advance_to` |
| Traffic counters | `Network` | `send`, `advance_to` |

No module mutates another node's fields directly. All cross-node effects pass
through immutable messages returned by handlers and routed by `Cluster`.

### Immediate Leader Mutations

Two node operations intentionally have immediate local effects:

- Term-changing decisions: `start_election` immediately increments term and
  sets `voted_for`, because a candidate must persist that decision before
  soliciting votes.
- `propose`: appends to the leader's own log and returns a receipt. The cluster
  harness then immediately broadcasts replication RPCs. A direct node user can
  call `broadcast_append_entries()` or wait for the next heartbeat tick.

Only a single-node leader can commit inside `propose`, because its own log is
already a strict majority. A multi-node proposal remains uncommitted until
acknowledgments arrive through `handle_message`.

## 6. Determinism

Determinism is enforced by construction rather than by snapshotting the Python
interpreter:

- **Time:** logical integers only. No `time`, `datetime`, `asyncio`, or threads.
- **Randomness:** one master `random.Random(seed)` generates per-node seeds in
  sorted node-id order. Each node uses its own `Random` solely for election
  timeouts.
- **Message order:** a heap keyed by `(deliver_at, sequence)` gives a total
  order even when many messages share a delivery tick.
- **Node ordering:** construction, timer ticks, diagnostic dumps, and majority
  scans use sorted node ids.
- **Immutable payloads:** frozen dataclasses make it impossible for one handler
  to rewrite a message another node will later observe.
- **No external state:** network counters, partition topology, and node state
  are all owned inside `Cluster`.

`Cluster.describe()` is intentionally deterministic. Tests compare it across
two runs of the same seed and operation trace, in addition to comparing logs,
terms, commits, and applied histories.

## 7. Invariant Layers

Safety checking is layered so each failure points to the narrowest useful
scope.

### Layer 1: Payload Validation

`messages.py` rejects structurally impossible values before they enter a node:
negative indices, malformed sentinel pairs, decreasing entry terms, or entry
terms above the enclosing RPC term.

### Layer 2: Log Structural Constraints

`RaftLog` enforces one-based lookup, valid inclusive ranges, and non-negative
truncation boundaries. It raises `IndexError` for invalid indices and `TypeError`
for non-entry values.

### Layer 3: Node State Invariants

`RaftNode.check_invariants` checks:

- `current_term >= 0` and no log entry term exceeds `current_term`
- log entry terms are nondecreasing
- `0 <= last_applied <= commit_index <= log.last_index`
- `applied_entries` has exactly `last_applied` records matching the log prefix
- a leader names itself as leader and voted for itself
- leader `next_index` and `match_index` keys equal the peer set
- leader index bounds and `next_index >= match_index + 1`
- a non-leader has no leader replication maps or heartbeat deadline and does not
  name itself as leader
- a candidate voted for itself

`_handle_append_entries_request` separately rejects two conditions that a valid
Raft history cannot produce:

- two different commands for the same `(index, term)`
- an attempt to overwrite an index at or below `commit_index`

### Layer 4: Cluster Safety Invariants

`Cluster.check_invariants` runs every local invariant and then checks:

- **Election safety:** no two leaders share a term.
- **Log matching:** for every node pair, if entries at index `i` have the same
  term, their complete prefixes `1..i` are identical.
- **Committed agreement:** for every node pair, every index both nodes have
  committed contains identical entries.

### Layer 5: Test-Only Properties

The safety tests add properties that are useful to check externally:

- every committed entry remains present on at least a strict majority
- terms and commit indices never decrease
- applied history never changes an existing prefix
- same-seed replay is fully reproducible

## 8. Error and Failure Model

| Event | Behavior |
| --- | --- |
| Send across active partition | `Network.send` returns `False`; `rejected_on_send` increments |
| In-flight message dies at partition | Removed in `advance_to`; `dropped_in_flight` increments |
| Stale leader accepts proposal | Local append and receipt succeed; no commit without majority |
| Stale leader receives higher term | Steps down immediately; uncommitted suffix may later truncate |
| Proposal targets follower through `Cluster.propose` | `NotLeaderError` includes the follower's known leader |
| `Cluster.propose` finds zero or multiple leaders | `NotLeaderError("<cluster>", None)` |
| Bounded wait expires | `SimulationTimeout` includes elapsed ticks and `describe()` |
| Invalid RPC payload | `ValueError` from dataclass validation |
| Invalid partition description | `NetworkTopologyError` |
| Node local or cluster safety violation | `InvariantViolation` |

The `Cluster.replicate` helper waits until some node reports a commit covering
the exact `(index, term)` receipt. If a leader loses power and the entry is
overwritten before committing, the helper times out rather than retrying under
the same index. This avoids pretending that the simulator provides exactly-once
client sessions.

## 9. Public API Summary

### Cluster Construction

```python
cluster = Cluster(
    ["A", "B", "C", "D", "E"],
    seed=7,
    election_timeout_range=(15, 30),
    heartbeat_interval=5,
    rpc_delay=1,
)
```

### Driving and Inspecting

| Method or property | Purpose |
| --- | --- |
| `advance(ticks=1)` | Run logical ticks |
| `advance_until(predicate, timeout=500, description=...)` | Tick until a condition is true |
| `wait_for_leader(among=None, timeout=500)` | Wait for exactly one leader in the eligible set |
| `now` | Current logical tick |
| `majority` | Strict majority size |
| `leaders()` | Every node claiming leadership, including stale leaders |
| `leader_id()` | Unique leader id, or `None` when zero or several exist |
| `describe()` | Deterministic multi-node diagnostic report |
| `check_invariants()` | Validate local and cross-node safety properties |

### Partition and Client Operations

| Method | Purpose |
| --- | --- |
| `partition(*groups)` | Install disjoint connectivity groups |
| `isolate(node_id)` | Disconnect one node from all peers |
| `heal()` | Restore full connectivity |
| `propose(command, leader_id=None)` | Append on a leader and send immediate replication RPCs |
| `replicate(command, leader_id=None, timeout=300)` | Propose and wait for commitment |
| `replicate_many(commands, ...)` | Commit commands in order |
| `applied_commands(node_id)` | Return one node's applied command history |

`wait_for_leader(among=group)` is the preferred API when a partition has a
known majority group. Without `among`, the method waits until the entire cluster
has exactly one leader, which is useful after healing.

## 10. Extension Points

### Snapshots and Log Compaction

Introduce an `InstallSnapshotRequest`/`Response` pair in `messages.py`, add
snapshot metadata (`last_included_index`, `last_included_term`) to `RaftNode`,
and compact the `RaftLog` prefix. `next_index` can temporarily fall at or before
the snapshot boundary; the leader then sends a snapshot instead of
`AppendEntries`. The current conflict-backtracking logic remains valid for the
uncompacted suffix.

### Pre-Vote

Add `PreVoteRequest` and `PreVoteResponse` messages that query whether a node
would grant a vote without changing `current_term` or `voted_for`. Only start a
real election after a pre-vote majority. This reduces term inflation by
isolated stale nodes without changing election safety.

### Leader No-Op

On `_become_leader`, append a distinguished entry representing no state-machine
command, or make `LogEntry.command` optional. The existing current-term commit
rule then commits the no-op and all earlier entries as soon as a majority
acknowledges it. Tests that inspect applied commands would filter the no-op.

### Deterministic Network Faults

`Network.send` is the single admission point for messages. A fault policy can
be injected there using the network's seeded random stream or a scripted
schedule:

- deterministic per-link drop patterns
- duplicate enqueue
- variable delivery delay
- reordering within a link

Because `Network` owns queue order and delivery, `RaftNode` does not need to
change for transport faults.

### Persistent Storage

Add a storage interface with `save_term_vote`, `append_log`, `truncate_log`, and
`save_commit`. Call it before returning from state-changing handlers. A crash
test could recreate `RaftNode` from storage with volatile state reset.

### Real State Machine

Replace the append-only `applied_entries` behavior with an injected
deterministic state-machine interface, for example `apply(index, command)` and
`snapshot()`. The Raft layer only requires deterministic, ordered application.

## 11. Notable Design Decisions

1. **Logical ticks over event timestamps.** A fixed integer tick is simpler to
   inspect and reason about than fractional time. `rpc_delay` and timeout values
   are expressed in the same unit.
2. **Messages carry no routing metadata.** `sender` is part of each RPC
   dataclass, while `Outgoing` supplies the destination separately. The network
   routes envelopes; the node handles Raft payloads.
3. **Partition checks at send and delivery.** Checking only at send misses
   in-flight traffic; checking only at delivery lets components keep generating
   doomed sends without reflecting the active topology. Both checks make the
   behavior explicit and measurable.
4. **Full-suffix replication.** Every request sends all missing entries through
   the leader's end. This keeps catch-up fast and the harness small. A
   production implementation would cap batch size.
5. **Immediate conflict retry.** A failed response updates `next_index` and
   immediately emits the corrected request. This removes one heartbeat of delay
   per backtracking round while preserving the same safety properties.
6. **Strict internal assertions.** Impossible log and commit conditions raise
   rather than silently degrading. Tests can then distinguish expected
   distributed failures from implementation bugs.
7. **No client session layer.** `propose` and `replicate` are deliberately thin
   wrappers around Raft, not a full linearizable client protocol.

## 12. Concurrency and Scope

The entire simulator is single-threaded and synchronous. `RaftNode` is not
thread-safe and does not need locks because logical concurrency is modeled by
interleaving deliveries and ticks at deterministic points. Do not share one
`Cluster` between threads without external synchronization.

The code targets Python 3.10 or newer and uses only the standard library. There
are no environment variables, files, sockets, subprocesses, or hidden global
caches in the runtime path.
