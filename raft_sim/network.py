"""Deterministic in-process network with partition support.

The network is a priority queue of in-flight messages ordered by logical
delivery time and a monotonically increasing sequence number. Fixed delivery
delay gives FIFO delivery while links remain healthy without requiring any
wall-clock synchronization.

Partitions are modeled as disjoint connectivity groups:

* With no partition installed, every pair of nodes can communicate.
* With partition groups installed, two nodes can communicate only when both
  belong to the same group.
* Nodes omitted from a partition description are isolated from all nodes.

Connectivity is checked when a message is accepted and again when it is due
for delivery. Therefore a partition also drops messages that were already in
flight when the topology changed.
"""

from __future__ import annotations

from dataclasses import dataclass
import heapq
from typing import Iterable

from .errors import NetworkTopologyError
from .messages import Message


@dataclass(frozen=True, slots=True)
class Delivery:
    """A message whose scheduled delivery time has arrived and is reachable."""

    deliver_at: int
    sequence: int
    sender: str
    receiver: str
    message: Message


@dataclass(frozen=True, slots=True)
class NetworkStats:
    """Immutable traffic counter snapshot for a :class:`Network`.

    Two conservation equations always hold for a snapshot:

    ``attempted == accepted + rejected_on_send``
    ``accepted == delivered + dropped_in_flight + in_flight``

    ``dropped_by_partition`` is the sum of both partition-related drop
    counters and is provided as a convenience view.
    """

    attempted: int
    accepted: int
    delivered: int
    rejected_on_send: int
    dropped_in_flight: int
    in_flight: int

    @property
    def dropped_by_partition(self) -> int:
        """Total partition drops, whether rejected on send or in flight."""

        return self.rejected_on_send + self.dropped_in_flight


class Network:
    """A simulated message transport over a fixed set of node identifiers."""

    def __init__(self, node_ids: Iterable[str], *, rpc_delay: int = 1) -> None:
        ids = tuple(node_ids)
        if not ids:
            raise ValueError("a network requires at least one node")
        if any(not isinstance(node_id, str) or not node_id for node_id in ids):
            raise ValueError("node ids must be non-empty strings")
        if len(set(ids)) != len(ids):
            raise ValueError("node ids must be unique")
        if isinstance(rpc_delay, bool) or not isinstance(rpc_delay, int):
            raise ValueError("rpc_delay must be an integer")
        if rpc_delay < 1:
            raise ValueError("rpc_delay must be >= 1 logical tick")

        self.node_ids = tuple(sorted(ids))
        self._node_id_set = frozenset(self.node_ids)
        self.rpc_delay = rpc_delay
        self._now = 0
        self._sequence = 0
        self._queue: list[tuple[int, int, str, str, Message]] = []
        self._partitions: tuple[frozenset[str], ...] | None = None
        self._attempted = 0
        self._accepted = 0
        self._delivered = 0
        self._rejected_on_send = 0
        self._dropped_in_flight = 0

    @property
    def now(self) -> int:
        """Current logical time of the network."""

        return self._now

    @property
    def pending(self) -> int:
        """Number of accepted messages still waiting for their delivery tick."""

        return len(self._queue)

    @property
    def stats(self) -> NetworkStats:
        """Return a consistent snapshot of traffic counters."""

        return NetworkStats(
            attempted=self._attempted,
            accepted=self._accepted,
            delivered=self._delivered,
            rejected_on_send=self._rejected_on_send,
            dropped_in_flight=self._dropped_in_flight,
            in_flight=len(self._queue),
        )

    @property
    def partitions(self) -> tuple[frozenset[str], ...] | None:
        """Return the active partition groups, or ``None`` when fully healed."""

        return self._partitions

    @property
    def topology(self) -> tuple[tuple[str, ...], ...] | None:
        """Return a sorted, printable partition topology."""

        if self._partitions is None:
            return None
        return tuple(tuple(sorted(group)) for group in self._partitions)

    def _require_node(self, node_id: str, role: str) -> None:
        if node_id not in self._node_id_set:
            raise NetworkTopologyError(f"unknown {role} node {node_id!r}")

    def is_connected(self, first: str, second: str) -> bool:
        """Return whether messages can flow between two nodes right now."""

        self._require_node(first, "source")
        self._require_node(second, "destination")
        if first == second:
            return True
        if self._partitions is None:
            return True
        return any(
            first in group and second in group for group in self._partitions
        )

    def set_partition(self, *groups: Iterable[str]) -> None:
        """Install a partition described by disjoint connectivity groups.

        Nodes must occur in at most one group. Nodes that do not occur in any
        group are isolated from every node. Calling this method replaces the
        previous topology.
        """

        if not groups:
            raise NetworkTopologyError(
                "set_partition requires at least one group; use heal() to reconnect"
            )
        normalized: list[frozenset[str]] = []
        seen: set[str] = set()
        for raw_group in groups:
            if isinstance(raw_group, (str, bytes)):
                raise NetworkTopologyError(
                    "each partition group must be an iterable of node ids, "
                    "not a string"
                )
            group = frozenset(raw_group)
            if not group:
                raise NetworkTopologyError("partition groups cannot be empty")
            unknown = group - self._node_id_set
            if unknown:
                rendered = ", ".join(repr(node_id) for node_id in sorted(unknown))
                raise NetworkTopologyError(f"unknown node(s) in partition: {rendered}")
            overlap = seen & group
            if overlap:
                rendered = ", ".join(repr(node_id) for node_id in sorted(overlap))
                raise NetworkTopologyError(
                    f"node(s) appear in multiple partition groups: {rendered}"
                )
            seen.update(group)
            normalized.append(group)
        normalized.sort(key=lambda group: tuple(sorted(group)))
        self._partitions = tuple(normalized)

    def isolate(self, node_id: str) -> None:
        """Disconnect one node from every other node."""

        self._require_node(node_id, "isolated")
        groups: list[set[str]] = [{node_id}]
        remainder = set(self.node_ids) - {node_id}
        if remainder:
            groups.append(remainder)
        self.set_partition(*groups)

    def heal(self) -> None:
        """Remove all partitions and restore full connectivity."""

        self._partitions = None

    def send(self, sender: str, receiver: str, message: Message) -> bool:
        """Attempt to send ``message`` and report whether it entered the network.

        A send across an active partition is dropped immediately and returns
        ``False``. An accepted message can still be dropped at delivery time
        if a partition forms while it is in flight.
        """

        self._require_node(sender, "source")
        self._require_node(receiver, "destination")
        if sender == receiver:
            raise NetworkTopologyError("a node cannot send a message to itself")

        self._attempted += 1
        if not self.is_connected(sender, receiver):
            self._rejected_on_send += 1
            return False

        self._sequence += 1
        deliver_at = self._now + self.rpc_delay
        heapq.heappush(
            self._queue,
            (deliver_at, self._sequence, sender, receiver, message),
        )
        self._accepted += 1
        return True

    def advance_to(self, now: int) -> tuple[Delivery, ...]:
        """Advance logical time and return all reachable due deliveries.

        Returned deliveries preserve ``(deliver_at, sequence)`` order. A due
        message whose route is partitioned is removed and counted as dropped
        rather than returned.
        """

        if isinstance(now, bool) or not isinstance(now, int):
            raise ValueError("logical time must be an integer")
        if now < self._now:
            raise ValueError(
                f"logical time cannot move backwards from {self._now} to {now}"
            )
        self._now = now
        due: list[Delivery] = []
        while self._queue and self._queue[0][0] <= now:
            deliver_at, sequence, sender, receiver, message = heapq.heappop(
                self._queue
            )
            if not self.is_connected(sender, receiver):
                self._dropped_in_flight += 1
                continue
            self._delivered += 1
            due.append(
                Delivery(
                    deliver_at=deliver_at,
                    sequence=sequence,
                    sender=sender,
                    receiver=receiver,
                    message=message,
                )
            )
        return tuple(due)


__all__ = ["Delivery", "Network", "NetworkStats"]
