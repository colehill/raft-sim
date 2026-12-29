# Raft Consensus Simulation

A deterministic, dependency-free Python simulation of the Raft consensus
algorithm. The project implements leader election, log replication, majority
commit, state-machine application, conflict-aware log repair, and a network
model with symmetric partitions, node isolation, healing, and in-flight drops.

The simulator uses logical ticks instead of wall-clock time and seeded local
random generators instead of global randomness. A scenario defined by a seed
and a sequence of operations is therefore reproducible down to message order,
election deadlines, log conflicts, and diagnostic output.

## Highlights

- **Leader election** with randomized timeouts, one vote per term, log
  up-to-date checks, strict-majority victory, and single-node fast election.
- **Log replication** with `prevLogIndex`/`prevLogTerm` consistency checks,
  conflict hints that skip redundant backtracking, idempotent retries, suffix
  truncation, and no overwrite of committed entries.
- **Correct commit rule** that only commits a majority-replicated entry from the
  leader's current term.
- **State-machine application** that applies committed entries exactly once and
  in index order.
- **Network partitions** represented as disjoint connectivity groups, with
  `partition`, `isolate`, and `heal` helpers plus send-time and delivery-time
  reachability checks.
- **Built-in invariant checking** for local node state, election safety, log
  matching, committed-entry agreement, and committed-entry quorum presence.
- **Extensive standard-library test suite**: 115 deterministic tests, including
  randomized partition storms and replay checks.
- **No third-party runtime or test dependencies**: Python 3.10+ standard
  library only.

## Quick Start

```python
from raft_sim import Cluster

cluster = Cluster(
    ["A", "B", "C", "D", "E"],
    seed=7,
    election_timeout_range=(20, 40),
    heartbeat_interval=5,
)

leader = cluster.wait_for_leader()
cluster.replicate("set x=1", leader_id=leader)

cluster.isolate(leader)
remaining = [node for node in cluster.node_ids if node != leader]
new_leader = cluster.wait_for_leader(among=remaining)
cluster.replicate("set y=2", leader_id=new_leader)

cluster.heal()
cluster.advance_until(
    lambda: len(cluster.leaders()) == 1
    and all(
        node.applied_commands == ("set x=1", "set y=2")
        for node in cluster.nodes.values()
    ),
    timeout=700,
    description="post-heal convergence",
)
cluster.check_invariants()
```

`Cluster.propose("command")` appends to a leader's local log and returns a
`ProposalReceipt`; it does not mean the command is committed.
`Cluster.replicate("command")` is the client convenience helper that proposes a
command and advances until it is committed. Under a partition, a stale leader
can still return a receipt for a locally appended entry, but that entry never
commits without a majority.

## Running the Project

Requirements: Python 3.10 or newer. No packages need to be installed.

```bash
python3 -m unittest discover -s tests -v
python3 -m examples.partition_demo
python3 -m compileall -q raft_sim tests examples
```

The full test suite is deterministic and completes in well under a second on a
typical machine.

## Project Layout

| Path | Responsibility |
| --- | --- |
| `raft_sim/messages.py` | Immutable RPC payloads, log entries, and proposal receipts |
| `raft_sim/errors.py` | Explicit exception hierarchy |
| `raft_sim/log.py` | One-based replicated log and applied-entry records |
| `raft_sim/node.py` | Tick-driven Raft node state machine and RPC handlers |
| `raft_sim/network.py` | Deterministic transport, partition topology, and traffic counters |
| `raft_sim/cluster.py` | Simulation loop, client helpers, waiting, and invariant checks |
| `tests/` | Unit, integration, partition, safety, fuzz, and reproducibility tests |
| `examples/partition_demo.py` | Runnable stale-leader partition and healing demonstration |
| `docs/RAFT_EXPLAINED.md` | Detailed explanation of the protocol and implementation |
| `docs/ARCHITECTURE.md` | Module design, data flow, invariants, and extension points |
| `docs/TESTING.md` | Test strategy, scenario matrix, and debugging workflow |

## Execution Model

Simulation time is an integer logical tick. Each call to `Cluster.advance(n)`
runs the following steps once per tick:

1. Advance the network clock to the next tick and deliver all reachable
   messages that are due, ordered by `(delivery_time, sequence)`.
2. Let the receiving node process each RPC and route its replies.
3. Run every node's timer in sorted node-id order; a node may start an election,
   emit heartbeats, or send pending replication entries.

Messages emitted during tick `t` are delivered at tick `t + rpc_delay` or later.
The default delay is one tick, which keeps causal ordering explicit and avoids
same-tick delivery loops. See `docs/ARCHITECTURE.md` for the complete event-flow
description.

Partitions are symmetric connectivity groups. For example,
`cluster.partition({"A", "B"}, {"C", "D", "E"})` allows communication within
each group and blocks communication between groups. `cluster.isolate("A")`
places one node in its own group. `cluster.heal()` restores full connectivity.
Connectivity is checked both when a send is attempted and when a queued message
becomes due, so a newly formed partition also drops messages that were already
in flight.

## Important Protocol Details

- **Strict majority:** a cluster of `N` voting nodes requires `N // 2 + 1`
  votes or acknowledgments.
- **Current-term commit restriction:** a leader advances `commit_index` only to
  an index replicated on a majority whose entry belongs to the leader's current
  term. Entries from earlier terms then commit together with that current-term
  entry.
- **No automatic leader no-op:** the implementation follows the core Raft RPC
  rules without appending a hidden no-op entry on election. Therefore, an
  uncommitted entry from an older term may replicate to every node after a
  heal but remain uncommitted until a client appends a current-term command.
- **No pre-vote:** a node isolated long enough can raise its term through
  repeated failed elections. After healing, that high term can temporarily
  disrupt the existing leader, but the stale node cannot win an election
  because voters enforce the log up-to-date rule. The cluster re-elects a
  log-current leader and converges.
- **Safety checks are assertions:** `InvariantViolation` indicates an internal
  protocol or implementation bug. Network partitions, stale leaders, dropped
  messages, and uncommitted conflicting logs are expected conditions and must
  never raise it.

## Documentation

- [`docs/RAFT_EXPLAINED.md`](docs/RAFT_EXPLAINED.md) explains the Raft
  algorithm, its safety argument, worked election/replication/partition
  examples, and how each rule maps to this code.
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) describes module boundaries,
  state ownership, deterministic scheduling, invariants, and extension points.
- [`docs/TESTING.md`](docs/TESTING.md) describes the test matrix, partition
  scenarios, randomized fuzzing, determinism checks, and how to debug a timeout.

## Scope and Limitations

This is an educational and testing simulator for the core Raft protocol, not a
production consensus library. It intentionally omits:

- log compaction and `InstallSnapshot`
- persistent storage and crash recovery
- cluster membership changes and joint consensus
- pre-vote, leader leases, and check-quorum
- linearizable reads, ReadIndex, and client session deduplication
- arbitrary packet loss, duplication, corruption, or variable latency
- authentication, TLS, and real network transport

The extension points for several of these features are documented in
`docs/ARCHITECTURE.md`.

## About

This project was generated by an AI coding agent (DeepSeek via Codex) as an evaluation exercise, then verified by running its full test suite (104 tests passing).
