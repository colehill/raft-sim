"""Deterministic Raft consensus simulation.

The package implements the Raft leader-election and log-replication protocol
with a logical-clock simulator and first-class network partitions. It has no
third-party dependencies and is intended for education, protocol experiments,
and deterministic safety testing.
"""

from .cluster import Cluster
from .errors import (
    InvariantViolation,
    NetworkTopologyError,
    NotLeaderError,
    ProtocolError,
    RaftError,
    SimulationTimeout,
)
from .log import AppliedEntry, RaftLog
from .messages import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    LogEntry,
    Message,
    ProposalReceipt,
    RequestVoteRequest,
    RequestVoteResponse,
)
from .network import Delivery, Network, NetworkStats
from .node import Outgoing, RaftNode, Role

__all__ = [
    "AppendEntriesRequest",
    "AppendEntriesResponse",
    "AppliedEntry",
    "Cluster",
    "Delivery",
    "InvariantViolation",
    "LogEntry",
    "Message",
    "Network",
    "NetworkStats",
    "NetworkTopologyError",
    "NotLeaderError",
    "Outgoing",
    "ProposalReceipt",
    "ProtocolError",
    "RaftError",
    "RaftLog",
    "RaftNode",
    "RequestVoteRequest",
    "RequestVoteResponse",
    "Role",
    "SimulationTimeout",
]
