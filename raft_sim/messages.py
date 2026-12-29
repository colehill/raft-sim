"""Immutable protocol messages and client-facing receipts.

All Raft RPC payloads are frozen dataclasses. Immutability makes accidental
aliasing impossible in the deterministic simulator and makes message traces
safe to inspect after delivery.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Union


def _require_non_empty_string(value: object, field_name: str) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be a non-empty string")


def _require_int_at_least(value: object, minimum: int, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{field_name} must be an integer >= {minimum}")


@dataclass(frozen=True, slots=True)
class LogEntry:
    """A single replicated log entry.

    Log indices are implicit: the first entry has index 1, the second has
    index 2, and so on. Keeping the index out of the payload avoids an entry
    disagreeing with its position in a :class:`~raft_sim.log.RaftLog`.
    """

    term: int
    command: str

    def __post_init__(self) -> None:
        _require_int_at_least(self.term, 1, "term")
        _require_non_empty_string(self.command, "command")


@dataclass(frozen=True, slots=True)
class RequestVoteRequest:
    """Candidate-to-peer vote solicitation (Raft RPC ``RequestVote``)."""

    sender: str
    term: int
    last_log_index: int
    last_log_term: int

    def __post_init__(self) -> None:
        _require_non_empty_string(self.sender, "sender")
        _require_int_at_least(self.term, 1, "term")
        _require_int_at_least(self.last_log_index, 0, "last_log_index")
        _require_int_at_least(self.last_log_term, 0, "last_log_term")
        if self.last_log_index == 0 and self.last_log_term != 0:
            raise ValueError("an empty log must have last_log_term == 0")
        if self.last_log_index > 0 and self.last_log_term == 0:
            raise ValueError("a non-empty log must have last_log_term >= 1")


@dataclass(frozen=True, slots=True)
class RequestVoteResponse:
    """Receiver's reply to ``RequestVoteRequest``."""

    sender: str
    term: int
    vote_granted: bool

    def __post_init__(self) -> None:
        _require_non_empty_string(self.sender, "sender")
        _require_int_at_least(self.term, 1, "term")
        if not isinstance(self.vote_granted, bool):
            raise ValueError("vote_granted must be a bool")


@dataclass(frozen=True, slots=True)
class AppendEntriesRequest:
    """Leader-to-follower replication or heartbeat (Raft ``AppendEntries``).

    ``entries`` are contiguous and start at ``prev_log_index + 1``. An empty
    tuple is a heartbeat, though a heartbeat may also carry pending entries
    when a follower is behind.
    """

    sender: str
    term: int
    prev_log_index: int
    prev_log_term: int
    entries: tuple[LogEntry, ...]
    leader_commit: int

    def __post_init__(self) -> None:
        _require_non_empty_string(self.sender, "sender")
        _require_int_at_least(self.term, 1, "term")
        _require_int_at_least(self.prev_log_index, 0, "prev_log_index")
        _require_int_at_least(self.prev_log_term, 0, "prev_log_term")
        _require_int_at_least(self.leader_commit, 0, "leader_commit")
        if not isinstance(self.entries, tuple):
            object.__setattr__(self, "entries", tuple(self.entries))
        if any(not isinstance(entry, LogEntry) for entry in self.entries):
            raise ValueError("entries must contain only LogEntry instances")
        previous_term = self.prev_log_term
        for entry in self.entries:
            if entry.term > self.term:
                raise ValueError("an entry term cannot exceed the RPC term")
            if entry.term < previous_term:
                raise ValueError("entry terms must be nondecreasing")
            previous_term = entry.term
        if self.prev_log_index == 0 and self.prev_log_term != 0:
            raise ValueError("prev_log_index == 0 requires prev_log_term == 0")
        if self.prev_log_index > 0 and self.prev_log_term == 0:
            raise ValueError("prev_log_index > 0 requires prev_log_term >= 1")


@dataclass(frozen=True, slots=True)
class AppendEntriesResponse:
    """Follower's reply to ``AppendEntriesRequest``.

    On success, ``match_index`` is the index through which the follower
    matches the leader after processing the RPC. On failure, the optional
    conflict hints let the leader skip many identical backtracking rounds.
    """

    sender: str
    term: int
    success: bool
    match_index: int = 0
    conflict_index: Optional[int] = None
    conflict_term: Optional[int] = None

    def __post_init__(self) -> None:
        _require_non_empty_string(self.sender, "sender")
        _require_int_at_least(self.term, 1, "term")
        if not isinstance(self.success, bool):
            raise ValueError("success must be a bool")
        _require_int_at_least(self.match_index, 0, "match_index")
        if self.conflict_index is not None:
            _require_int_at_least(self.conflict_index, 1, "conflict_index")
        if self.conflict_term is not None:
            _require_int_at_least(self.conflict_term, 1, "conflict_term")


@dataclass(frozen=True, slots=True)
class ProposalReceipt:
    """Result of appending a client command to a leader's local log.

    A receipt is not proof of commitment. Callers must wait until
    ``proposal.index`` is committed; the cluster harness provides
    :meth:`raft_sim.cluster.Cluster.replicate` for that purpose.
    """

    leader_id: str
    index: int
    term: int
    command: str

    def __post_init__(self) -> None:
        _require_non_empty_string(self.leader_id, "leader_id")
        _require_int_at_least(self.index, 1, "index")
        _require_int_at_least(self.term, 1, "term")
        _require_non_empty_string(self.command, "command")


RPCRequest = Union[RequestVoteRequest, AppendEntriesRequest]
RPCResponse = Union[RequestVoteResponse, AppendEntriesResponse]
Message = Union[
    RequestVoteRequest,
    RequestVoteResponse,
    AppendEntriesRequest,
    AppendEntriesResponse,
]

__all__ = [
    "AppendEntriesRequest",
    "AppendEntriesResponse",
    "LogEntry",
    "Message",
    "ProposalReceipt",
    "RPCRequest",
    "RPCResponse",
    "RequestVoteRequest",
    "RequestVoteResponse",
]
