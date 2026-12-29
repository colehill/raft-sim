"""Exception hierarchy for the Raft simulation.

The exception types are intentionally small and explicit so tests and the
cluster harness can distinguish protocol-level misuse from a simulation
timeout or a safety-invariant violation.
"""

from __future__ import annotations


class RaftError(Exception):
    """Base class for all simulation-specific errors."""


class NotLeaderError(RaftError):
    """Raised when a client operation targets a node that is not the leader."""

    def __init__(self, node_id: str, leader_id: str | None = None) -> None:
        self.node_id = node_id
        self.leader_id = leader_id
        hint = f" (known leader: {leader_id})" if leader_id is not None else ""
        super().__init__(f"node {node_id!r} is not the leader{hint}")


class SimulationTimeout(RaftError):
    """Raised when a bounded wait does not observe the requested condition."""


class NetworkTopologyError(RaftError):
    """Raised when a partition description is invalid for a network."""


class ProtocolError(RaftError):
    """Raised when a routed message is internally inconsistent."""


class InvariantViolation(RaftError):
    """Raised when a Raft safety invariant is violated.

    Reaching this exception in a test indicates a bug in the implementation,
    not an expected distributed-systems failure mode. Network partitions and
    stale leaders must preserve safety without raising this error.
    """
