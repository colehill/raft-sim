"""Deterministic cluster harness for running Raft simulations.

``Cluster`` connects :class:`~raft_sim.node.RaftNode` instances through a
:class:`~raft_sim.network.Network` and advances one logical tick at a time.
Each tick first delivers messages that are due and then lets every node run
its timers in sorted node-id order. Because all randomness comes from seeded
local generators and the message queue has a total order, a scenario is fully
reproducible.
"""

from __future__ import annotations

import random
from typing import Callable, Iterable, Optional

from .errors import InvariantViolation, NotLeaderError, SimulationTimeout
from .messages import ProposalReceipt
from .network import Network, NetworkStats
from .node import Outgoing, RaftNode, Role


class Cluster:
    """A reproducible in-process Raft cluster.

    Parameters
    ----------
    node_ids:
        Unique string identifiers for all voting servers.
    seed:
        Seed for the node-local election-timeout generators. The same seed and
        the same sequence of cluster operations always produce identical state.
    election_timeout_range:
        Inclusive randomized election timeout range in logical ticks.
    heartbeat_interval:
        Leader heartbeat interval in logical ticks.
    rpc_delay:
        Fixed one-way message delivery delay in logical ticks.
    """

    def __init__(
        self,
        node_ids: Iterable[str],
        *,
        seed: int = 7,
        election_timeout_range: tuple[int, int] = (15, 30),
        heartbeat_interval: int = 5,
        rpc_delay: int = 1,
    ) -> None:
        if isinstance(node_ids, (str, bytes)):
            raise ValueError("node_ids must be an iterable of node ids, not a string")
        ids = tuple(node_ids)
        if not ids:
            raise ValueError("a cluster requires at least one node")
        if any(not isinstance(node_id, str) or not node_id for node_id in ids):
            raise ValueError("node ids must be non-empty strings")
        if len(set(ids)) != len(ids):
            raise ValueError("node ids must be unique")
        if isinstance(seed, bool) or not isinstance(seed, int):
            raise ValueError("seed must be an integer")

        self.node_ids = tuple(sorted(ids))
        self.seed = seed
        self._election_timeout_range = election_timeout_range
        self._heartbeat_interval = heartbeat_interval
        self._rpc_delay = rpc_delay
        self._now = 0
        self.network = Network(self.node_ids, rpc_delay=rpc_delay)

        seed_source = random.Random(seed)
        self.nodes: dict[str, RaftNode] = {}
        for node_id in self.node_ids:
            node_rng = random.Random(seed_source.getrandbits(64))
            peers = tuple(other for other in self.node_ids if other != node_id)
            self.nodes[node_id] = RaftNode(
                node_id,
                peers,
                election_timeout_range=election_timeout_range,
                heartbeat_interval=heartbeat_interval,
                rng=node_rng,
                initial_time=0,
            )

    @property
    def now(self) -> int:
        """Current logical tick."""

        return self._now

    @property
    def majority(self) -> int:
        """Strict majority size for this cluster."""

        return len(self.node_ids) // 2 + 1

    @property
    def network_stats(self) -> NetworkStats:
        """Traffic statistics for the underlying network."""

        return self.network.stats

    def node(self, node_id: str) -> RaftNode:
        """Return a node by id, raising ``KeyError`` for unknown ids."""

        return self.nodes[node_id]

    def leaders(self) -> tuple[str, ...]:
        """Return every node that currently believes it is leader.

        During a partition this can briefly contain more than one node at
        different terms: a stale leader cut off from the majority retains its
        role until it hears from a newer term. Two leaders in the same term
        would be a safety violation.
        """

        return tuple(
            node_id
            for node_id in self.node_ids
            if self.nodes[node_id].role is Role.LEADER
        )

    def leader_id(self) -> Optional[str]:
        """Return the unique leader id, or ``None`` if there are zero or several."""

        leaders = self.leaders()
        return leaders[0] if len(leaders) == 1 else None

    def partition(self, *groups: Iterable[str]) -> None:
        """Install a symmetric network partition described by connectivity groups."""

        self.network.set_partition(*groups)

    def isolate(self, node_id: str) -> None:
        """Disconnect one node from every other node."""

        self.network.isolate(node_id)

    def heal(self) -> None:
        """Remove every partition and restore full connectivity."""

        self.network.heal()

    def _send_outgoing(self, sender: str, outgoing: Iterable[Outgoing]) -> None:
        for destination, message in outgoing:
            if message.sender != sender:
                raise InvariantViolation(
                    f"node {sender!r} emitted a message claiming sender "
                    f"{message.sender!r}"
                )
            self.network.send(sender, destination, message)

    def _deliver_due(self, now: int) -> None:
        for delivery in self.network.advance_to(now):
            if delivery.message.sender != delivery.sender:
                raise InvariantViolation(
                    f"routed envelope sender {delivery.sender!r} disagrees with "
                    f"payload sender {delivery.message.sender!r}"
                )
            receiver = self.nodes[delivery.receiver]
            replies = receiver.handle_message(delivery.message, now=now)
            self._send_outgoing(delivery.receiver, replies)

    def advance(self, ticks: int = 1) -> None:
        """Advance the simulation by ``ticks`` logical time units.

        For each tick, all due messages are delivered in deterministic order,
        then each node's timers run in sorted node-id order. Messages emitted
        during a tick are scheduled at least one tick in the future.
        """

        if isinstance(ticks, bool) or not isinstance(ticks, int) or ticks < 0:
            raise ValueError("ticks must be a non-negative integer")
        for _ in range(ticks):
            self._now += 1
            self._deliver_due(self._now)
            for node_id in self.node_ids:
                outgoing = self.nodes[node_id].tick(self._now)
                self._send_outgoing(node_id, outgoing)

    def advance_until(
        self,
        predicate: Callable[[], bool],
        *,
        timeout: int = 500,
        description: str = "condition",
    ) -> None:
        """Advance tick by tick until ``predicate`` is true.

        ``predicate`` is checked once before any time passes and then after
        every tick. On timeout, :class:`SimulationTimeout` includes a compact
        dump of all nodes and network counters.
        """

        if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout < 0:
            raise ValueError("timeout must be a non-negative integer")
        if predicate():
            return
        for _ in range(timeout):
            self.advance(1)
            if predicate():
                return
        raise SimulationTimeout(
            f"timed out after {timeout} ticks waiting for {description}\n"
            f"{self.describe()}"
        )

    def _eligible_group(self, among: Iterable[str] | None) -> frozenset[str]:
        if among is None:
            return frozenset(self.node_ids)
        if isinstance(among, (str, bytes)):
            raise ValueError("among must be an iterable of node ids, not a string")
        eligible = frozenset(among)
        unknown = eligible - set(self.node_ids)
        if unknown:
            rendered = ", ".join(repr(node_id) for node_id in sorted(unknown))
            raise ValueError(f"unknown node(s) in eligible set: {rendered}")
        if not eligible:
            raise ValueError("eligible leader set cannot be empty")
        return eligible

    def wait_for_leader(
        self, *, among: Iterable[str] | None = None, timeout: int = 500
    ) -> str:
        """Advance until exactly one leader exists among the eligible nodes."""

        eligible = self._eligible_group(among)

        def has_single_leader() -> bool:
            return (
                sum(
                    1
                    for node_id in eligible
                    if self.nodes[node_id].role is Role.LEADER
                )
                == 1
            )

        description = f"exactly one leader among {sorted(eligible)}"
        self.advance_until(has_single_leader, timeout=timeout, description=description)
        return next(
            node_id
            for node_id in sorted(eligible)
            if self.nodes[node_id].role is Role.LEADER
        )

    def propose(
        self, command: str, *, leader_id: Optional[str] = None
    ) -> ProposalReceipt:
        """Append ``command`` on a leader and send immediate replication RPCs.

        If ``leader_id`` is omitted, the cluster must currently have exactly
        one leader. Passing an explicit id is useful for testing what a stale
        minority leader does with a client command.
        """

        target = leader_id if leader_id is not None else self.leader_id()
        if target is None:
            raise NotLeaderError("<cluster>", None)
        node = self.nodes[target]
        receipt = node.propose(command)
        self._send_outgoing(target, node.broadcast_append_entries())
        return receipt

    def replicate(
        self,
        command: str,
        *,
        leader_id: Optional[str] = None,
        timeout: int = 300,
    ) -> ProposalReceipt:
        """Propose a command and advance until it is committed.

        This convenience method is intended for healthy or freshly healed
        clusters. If the chosen leader loses leadership before committing the
        entry and the entry is overwritten, the wait times out rather than
        silently retrying a potentially duplicated command.
        """

        target = leader_id
        if target is None:
            target = self.leader_id()
        if target is None:
            target = self.wait_for_leader(timeout=timeout)
        receipt = self.propose(command, leader_id=target)

        def committed() -> bool:
            for node in self.nodes.values():
                if (
                    node.commit_index >= receipt.index
                    and node.log.term_at(receipt.index) == receipt.term
                ):
                    return True
            return False

        try:
            self.advance_until(
                committed,
                timeout=timeout,
                description=f"commit of proposal {receipt!r}",
            )
        except SimulationTimeout as error:
            raise SimulationTimeout(
                f"proposal {receipt!r} was not committed within {timeout} ticks\n"
                f"{self.describe()}"
            ) from error
        return receipt

    def replicate_many(
        self,
        commands: Iterable[str],
        *,
        leader_id: Optional[str] = None,
        timeout: int = 300,
    ) -> tuple[ProposalReceipt, ...]:
        """Commit commands one at a time, preserving their input order."""

        return tuple(
            self.replicate(command, leader_id=leader_id, timeout=timeout)
            for command in commands
        )

    def applied_commands(self, node_id: str) -> tuple[str, ...]:
        """Return the state machine command history of one node."""

        return self.nodes[node_id].applied_commands

    def check_invariants(self) -> None:
        """Validate local, election-safety, and log-safety invariants.

        The checks are deliberately redundant with the implementation. They
        are used heavily by scenario and randomized tests to catch subtle
        regressions that a simple end-state assertion could miss.
        """

        for node in self.nodes.values():
            node.check_invariants()
        self._check_election_safety()
        self._check_log_matching()
        self._check_committed_agreement()

    def _check_election_safety(self) -> None:
        leaders_by_term: dict[int, str] = {}
        for node_id in self.node_ids:
            node = self.nodes[node_id]
            if node.role is Role.LEADER:
                previous = leaders_by_term.get(node.current_term)
                if previous is not None:
                    raise InvariantViolation(
                        f"two leaders in term {node.current_term}: "
                        f"{previous!r} and {node_id!r}"
                    )
                leaders_by_term[node.current_term] = node_id

    def _check_log_matching(self) -> None:
        for first_position, first_id in enumerate(self.node_ids):
            first = self.nodes[first_id]
            first_entries = first.log.entries
            for second_id in self.node_ids[first_position + 1 :]:
                second = self.nodes[second_id]
                second_entries = second.log.entries

                shared_log = min(first.log.last_index, second.log.last_index)
                for index in range(1, shared_log + 1):
                    if first_entries[index - 1].term == second_entries[index - 1].term:
                        if first_entries[:index] != second_entries[:index]:
                            raise InvariantViolation(
                                f"log matching violated between {first_id!r} and "
                                f"{second_id!r} at index {index}"
                            )

    def _check_committed_agreement(self) -> None:
        for first_position, first_id in enumerate(self.node_ids):
            first = self.nodes[first_id]
            first_entries = first.log.entries
            for second_id in self.node_ids[first_position + 1 :]:
                second = self.nodes[second_id]
                second_entries = second.log.entries
                shared_commit = min(first.commit_index, second.commit_index)
                for index in range(1, shared_commit + 1):
                    if first_entries[index - 1] != second_entries[index - 1]:
                        raise InvariantViolation(
                            f"committed entries differ between {first_id!r} and "
                            f"{second_id!r} at index {index}"
                        )

    def _describe_node(self, node: RaftNode) -> str:
        log_terms = tuple(entry.term for entry in node.log.entries)
        if node.role is Role.LEADER:
            next_text = "{" + ",".join(
                f"{peer}:{node.next_index[peer]}" for peer in node.peers
            ) + "}"
            match_text = "{" + ",".join(
                f"{peer}:{node.match_index[peer]}" for peer in node.peers
            ) + "}"
        else:
            next_text = "-"
            match_text = "-"
        return (
            f"  {node.id}: role={node.role.value} term={node.current_term} "
            f"voted_for={node.voted_for} leader={node.leader_id} "
            f"commit={node.commit_index} applied={node.last_applied} "
            f"log={node.log.commands()} log_terms={log_terms} "
            f"next={next_text} match={match_text}"
        )

    def describe(self) -> str:
        """Return a compact, deterministic diagnostic dump of the cluster."""

        lines = [
            f"time={self._now} topology={self.network.topology} "
            f"network={self.network.stats}",
        ]
        for node_id in self.node_ids:
            lines.append(self._describe_node(self.nodes[node_id]))
        return "\n".join(lines)


__all__ = ["Cluster"]
