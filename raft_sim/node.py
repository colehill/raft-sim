"""A deterministic, tick-driven Raft node state machine.

``RaftNode`` owns all Raft state and implements the two RPC handlers from the
Raft paper: ``RequestVote`` and ``AppendEntries``. It is deliberately free of
threads, sockets, and wall-clock calls. Outgoing messages are returned to the
caller, which makes the node usable both through :class:`Cluster` and in
focused unit tests.

Time is represented by a non-negative integer logical tick supplied to
``tick`` and to every message handler. A node never reads a global clock.
"""

from __future__ import annotations

from enum import Enum
import random
from typing import Iterable, Optional

from .errors import InvariantViolation, NotLeaderError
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


class Role(str, Enum):
    """The three roles a Raft server can occupy in a term."""

    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


Outgoing = tuple[str, Message]


class RaftNode:
    """One server in a Raft cluster.

    Parameters
    ----------
    node_id:
        Unique non-empty identifier for this server.
    peers:
        Identifiers of every other voting server. The node computes the
        cluster size and strict majority from ``peers`` plus itself.
    election_timeout_range:
        Inclusive ``(minimum, maximum)`` range for randomized election
        timeouts, in logical ticks. Randomized timeouts avoid repeated split
        votes when several followers time out together.
    heartbeat_interval:
        Ticks between leader heartbeats. It must be strictly smaller than the
        minimum election timeout for a healthy cluster to remain stable.
    rng:
        Optional random source used only for election-timeout selection.
        Supplying a seeded ``random.Random`` makes behavior reproducible.
    initial_time:
        Logical time used to place the first election deadline. It defaults to
        0 so a freshly constructed cluster is ready for ticks starting at 1.
    """

    def __init__(
        self,
        node_id: str,
        peers: Iterable[str],
        *,
        election_timeout_range: tuple[int, int] = (15, 30),
        heartbeat_interval: int = 5,
        rng: random.Random | None = None,
        initial_time: int = 0,
    ) -> None:
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("node_id must be a non-empty string")
        peer_tuple = tuple(peers)
        if any(not isinstance(peer, str) or not peer for peer in peer_tuple):
            raise ValueError("every peer id must be a non-empty string")
        if len(set(peer_tuple)) != len(peer_tuple):
            raise ValueError("peer ids must be unique")
        if node_id in peer_tuple:
            raise ValueError("a node cannot list itself as a peer")
        low, high = election_timeout_range
        if isinstance(low, bool) or isinstance(high, bool):
            raise ValueError("election timeout bounds must be integers")
        if low < 1 or high < low:
            raise ValueError("election timeouts require 1 <= minimum <= maximum")
        if heartbeat_interval < 1:
            raise ValueError("heartbeat_interval must be >= 1")
        if initial_time < 0:
            raise ValueError("initial_time must be >= 0")

        self.id = node_id
        self.peers = tuple(sorted(peer_tuple))
        self.cluster_size = len(self.peers) + 1
        self.majority = self.cluster_size // 2 + 1
        self._election_timeout_range = (low, high)
        self.heartbeat_interval = heartbeat_interval
        self._rng = rng if rng is not None else random.Random(0)

        self.current_term = 0
        self.voted_for: Optional[str] = None
        self.role = Role.FOLLOWER
        self.log = RaftLog()
        self.commit_index = 0
        self.last_applied = 0
        self.applied_entries: list[AppliedEntry] = []
        self.leader_id: Optional[str] = None

        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self._votes_received: set[str] = set()
        self._election_deadline = initial_time + self._new_election_timeout()
        self._heartbeat_deadline: Optional[int] = None

    @property
    def election_deadline(self) -> int:
        """Logical tick at which a follower or candidate starts an election."""

        return self._election_deadline

    @property
    def heartbeat_deadline(self) -> Optional[int]:
        """Next scheduled heartbeat tick, or ``None`` for non-leaders."""

        return self._heartbeat_deadline

    @property
    def votes_granted(self) -> int:
        """Number of votes observed by the current candidate."""

        return len(self._votes_received)

    @property
    def applied_commands(self) -> tuple[str, ...]:
        """Commands applied to the local state machine, in index order."""

        return tuple(entry.command for entry in self.applied_entries)

    def _new_election_timeout(self) -> int:
        low, high = self._election_timeout_range
        return self._rng.randint(low, high)

    def _reset_election_deadline(self, now: int) -> None:
        self._election_deadline = now + self._new_election_timeout()

    def _step_down(
        self,
        term: int,
        now: int,
        *,
        leader_id: Optional[str],
        reset_deadline: bool,
    ) -> None:
        if term < self.current_term:
            raise InvariantViolation(
                f"node {self.id!r} cannot step down from term "
                f"{self.current_term} to {term}"
            )
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = Role.FOLLOWER
        self.leader_id = leader_id
        self._votes_received.clear()
        self._heartbeat_deadline = None
        self.next_index.clear()
        self.match_index.clear()
        if reset_deadline:
            self._reset_election_deadline(now)

    def propose(self, command: str) -> ProposalReceipt:
        """Append a client command to the leader's log.

        The entry is not considered committed merely because this method
        succeeds. A single-node leader can commit immediately; in a larger
        cluster the caller must wait for a majority acknowledgment.
        """

        if self.role is not Role.LEADER:
            raise NotLeaderError(self.id, self.leader_id)
        entry = LogEntry(term=self.current_term, command=command)
        index = self.log.append(entry)
        self._advance_commit_index()
        return ProposalReceipt(
            leader_id=self.id,
            index=index,
            term=self.current_term,
            command=command,
        )

    def tick(self, now: int) -> list[Outgoing]:
        """Advance timers to logical tick ``now`` and return outgoing messages."""

        if now < 0:
            raise ValueError("logical time must be >= 0")
        if self.role is Role.LEADER:
            if self._heartbeat_deadline is None or now >= self._heartbeat_deadline:
                self._heartbeat_deadline = now + self.heartbeat_interval
                return self.broadcast_append_entries()
            return []
        if now >= self._election_deadline:
            return self.start_election(now)
        return []

    def start_election(self, now: int) -> list[Outgoing]:
        """Begin a new term as a candidate and solicit votes from all peers."""

        self.current_term += 1
        self.role = Role.CANDIDATE
        self.voted_for = self.id
        self.leader_id = None
        self._votes_received = {self.id}
        self._heartbeat_deadline = None
        self.next_index.clear()
        self.match_index.clear()
        self._reset_election_deadline(now)

        if self.cluster_size == 1:
            return self._become_leader(now)

        request = RequestVoteRequest(
            sender=self.id,
            term=self.current_term,
            last_log_index=self.log.last_index,
            last_log_term=self.log.last_term,
        )
        return [(peer, request) for peer in self.peers]

    def _become_leader(self, now: int) -> list[Outgoing]:
        self.role = Role.LEADER
        self.leader_id = self.id
        self.next_index = {peer: self.log.last_index + 1 for peer in self.peers}
        self.match_index = {peer: 0 for peer in self.peers}
        self._heartbeat_deadline = now + self.heartbeat_interval
        return self.broadcast_append_entries()

    def broadcast_append_entries(self) -> list[Outgoing]:
        """Build one ``AppendEntries`` RPC per peer from the current leader."""

        if self.role is not Role.LEADER:
            return []
        return [
            (peer, self._append_entries_for(peer))
            for peer in self.peers
        ]

    def _append_entries_for(self, peer: str) -> AppendEntriesRequest:
        next_index = self.next_index.get(peer, self.log.last_index + 1)
        prev_index = next_index - 1
        return AppendEntriesRequest(
            sender=self.id,
            term=self.current_term,
            prev_log_index=prev_index,
            prev_log_term=self.log.term_at(prev_index),
            entries=self.log.entries_from(next_index),
            leader_commit=self.commit_index,
        )

    def _advance_commit_index(self) -> bool:
        """Advance commit index to the highest current-term majority index."""

        if self.role is not Role.LEADER:
            return False
        replicated = [self.log.last_index]
        replicated.extend(self.match_index[peer] for peer in self.peers)
        replicated.sort(reverse=True)
        candidate = replicated[self.majority - 1]
        if candidate <= self.commit_index:
            return False
        if self.log.term_at(candidate) != self.current_term:
            return False
        self.commit_index = candidate
        self._apply_committed()
        return True

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            next_index = self.last_applied + 1
            entry = self.log.entry_at(next_index)
            self.applied_entries.append(
                AppliedEntry(index=next_index, term=entry.term, command=entry.command)
            )
            self.last_applied = next_index

    def handle_message(self, message: Message, now: int) -> list[Outgoing]:
        """Process one inbound RPC and return all resulting outbound messages."""

        if now < 0:
            raise ValueError("logical time must be >= 0")
        if isinstance(message, RequestVoteRequest):
            return self._handle_request_vote_request(message, now)
        if isinstance(message, RequestVoteResponse):
            return self._handle_request_vote_response(message, now)
        if isinstance(message, AppendEntriesRequest):
            return self._handle_append_entries_request(message, now)
        if isinstance(message, AppendEntriesResponse):
            return self._handle_append_entries_response(message, now)
        raise TypeError(f"unsupported message type: {type(message).__name__}")

    def _handle_request_vote_request(
        self, request: RequestVoteRequest, now: int
    ) -> list[Outgoing]:
        if request.term < self.current_term:
            return self._reply_request_vote(request.sender, granted=False)

        if request.term > self.current_term:
            self._step_down(
                request.term, now, leader_id=None, reset_deadline=False
            )

        candidate_is_current = self.voted_for in (None, request.sender)
        candidate_log = (request.last_log_term, request.last_log_index)
        local_log = (self.log.last_term, self.log.last_index)
        candidate_is_up_to_date = candidate_log >= local_log
        granted = candidate_is_current and candidate_is_up_to_date

        if granted:
            self.voted_for = request.sender
            self._reset_election_deadline(now)

        return self._reply_request_vote(request.sender, granted=granted)

    def _reply_request_vote(
        self, destination: str, *, granted: bool
    ) -> list[Outgoing]:
        response = RequestVoteResponse(
            sender=self.id,
            term=self.current_term,
            vote_granted=granted,
        )
        return [(destination, response)]

    def _handle_request_vote_response(
        self, response: RequestVoteResponse, now: int
    ) -> list[Outgoing]:
        if response.term > self.current_term:
            self._step_down(
                response.term, now, leader_id=None, reset_deadline=True
            )
            return []
        if response.term < self.current_term or self.role is not Role.CANDIDATE:
            return []
        if response.sender not in self.peers or not response.vote_granted:
            return []

        self._votes_received.add(response.sender)
        if len(self._votes_received) >= self.majority:
            return self._become_leader(now)
        return []

    def _handle_append_entries_request(
        self, request: AppendEntriesRequest, now: int
    ) -> list[Outgoing]:
        if request.term < self.current_term:
            return self._reply_append_entries(request, success=False)

        if self.role is Role.LEADER and request.term == self.current_term:
            return self._reply_append_entries(request, success=False)

        self._step_down(
            request.term,
            now,
            leader_id=request.sender,
            reset_deadline=True,
        )

        if request.prev_log_index > self.log.last_index:
            return self._reply_append_entries(
                request,
                success=False,
                conflict_index=self.log.last_index + 1,
            )

        if not self.log.matches(request.prev_log_index, request.prev_log_term):
            conflict_term = self.log.term_at(request.prev_log_index)
            conflict_index = self.log.first_index_of_term(conflict_term)
            assert conflict_index is not None
            return self._reply_append_entries(
                request,
                success=False,
                conflict_index=conflict_index,
                conflict_term=conflict_term,
            )

        for offset, incoming in enumerate(request.entries, start=1):
            index = request.prev_log_index + offset
            if index <= self.log.last_index:
                existing = self.log.entry_at(index)
                if existing.term == incoming.term:
                    if existing != incoming:
                        raise InvariantViolation(
                            f"log matching violated on {self.id!r} at index "
                            f"{index}: term {incoming.term} has two commands"
                        )
                    continue
                if index <= self.commit_index:
                    raise InvariantViolation(
                        f"leader tried to overwrite committed index {index} "
                        f"on {self.id!r}"
                    )
                self.log.truncate_from(index)
                self.log.append(incoming)
            else:
                self.log.append(incoming)

        matched_through = request.prev_log_index + len(request.entries)
        new_commit = min(request.leader_commit, matched_through)
        if new_commit > self.commit_index:
            self.commit_index = new_commit
            self._apply_committed()

        return self._reply_append_entries(
            request,
            success=True,
            match_index=matched_through,
        )

    def _reply_append_entries(
        self,
        request: AppendEntriesRequest,
        *,
        success: bool,
        match_index: int = 0,
        conflict_index: int | None = None,
        conflict_term: int | None = None,
    ) -> list[Outgoing]:
        response = AppendEntriesResponse(
            sender=self.id,
            term=self.current_term,
            success=success,
            match_index=match_index,
            conflict_index=conflict_index,
            conflict_term=conflict_term,
        )
        return [(request.sender, response)]

    def _handle_append_entries_response(
        self, response: AppendEntriesResponse, now: int
    ) -> list[Outgoing]:
        if response.term > self.current_term:
            self._step_down(
                response.term, now, leader_id=None, reset_deadline=True
            )
            return []
        if response.term < self.current_term or self.role is not Role.LEADER:
            return []
        if response.sender not in self.peers:
            return []

        peer = response.sender
        if response.success:
            acknowledged = min(response.match_index, self.log.last_index)
            if acknowledged > self.match_index[peer]:
                self.match_index[peer] = acknowledged
            if acknowledged + 1 > self.next_index[peer]:
                self.next_index[peer] = acknowledged + 1
            self._advance_commit_index()
            return []

        old_next = self.next_index[peer]
        if old_next <= self.match_index[peer] + 1:
            return []

        new_next = self._next_index_after_rejection(peer, response)
        self.next_index[peer] = new_next
        return [(peer, self._append_entries_for(peer))]

    def _next_index_after_rejection(
        self, peer: str, response: AppendEntriesResponse
    ) -> int:
        old_next = self.next_index[peer]
        candidate_next = old_next - 1
        if response.conflict_term is not None:
            matching_term_index = self.log.last_index_of_term(
                response.conflict_term, max_index=old_next - 1
            )
            if matching_term_index is not None:
                candidate_next = matching_term_index + 1
            elif response.conflict_index is not None:
                candidate_next = response.conflict_index
        elif response.conflict_index is not None:
            candidate_next = response.conflict_index

        return max(
            1,
            self.match_index[peer] + 1,
            min(old_next - 1, candidate_next),
        )

    def check_invariants(self) -> None:
        """Validate local Raft state; raise ``InvariantViolation`` on failure."""

        if self.current_term < 0:
            raise InvariantViolation("current_term must be non-negative")
        if self.log.last_term > self.current_term:
            raise InvariantViolation(
                f"log term {self.log.last_term} exceeds current term "
                f"{self.current_term} on {self.id!r}"
            )
        entries = self.log.entries
        for previous, current in zip(entries, entries[1:]):
            if current.term < previous.term:
                raise InvariantViolation(
                    f"log terms decrease on {self.id!r}: "
                    f"{previous.term} followed by {current.term}"
                )
        if not 0 <= self.last_applied <= self.commit_index <= self.log.last_index:
            raise InvariantViolation(
                f"invalid indices on {self.id!r}: last_applied="
                f"{self.last_applied}, commit_index={self.commit_index}, "
                f"last_index={self.log.last_index}"
            )
        if len(self.applied_entries) != self.last_applied:
            raise InvariantViolation(
                f"applied entry count {len(self.applied_entries)} does not "
                f"match last_applied {self.last_applied} on {self.id!r}"
            )
        for expected_index, applied in enumerate(self.applied_entries, start=1):
            entry = self.log.entry_at(expected_index)
            if applied.index != expected_index or applied != AppliedEntry(
                index=expected_index, term=entry.term, command=entry.command
            ):
                raise InvariantViolation(
                    f"applied entry mismatch at index {expected_index} on {self.id!r}"
                )

        if self.role is Role.LEADER:
            if self.leader_id != self.id:
                raise InvariantViolation("leader must name itself as leader_id")
            if self.voted_for != self.id:
                raise InvariantViolation("leader must have voted for itself")
            if set(self.next_index) != set(self.peers):
                raise InvariantViolation("leader next_index keys do not match peers")
            if set(self.match_index) != set(self.peers):
                raise InvariantViolation("leader match_index keys do not match peers")
            for peer in self.peers:
                next_index = self.next_index[peer]
                match_index = self.match_index[peer]
                if not 1 <= next_index <= self.log.last_index + 1:
                    raise InvariantViolation(
                        f"next_index[{peer!r}]={next_index} out of range"
                    )
                if not 0 <= match_index <= self.log.last_index:
                    raise InvariantViolation(
                        f"match_index[{peer!r}]={match_index} out of range"
                    )
                if next_index < match_index + 1:
                    raise InvariantViolation(
                        f"next_index[{peer!r}] < match_index[{peer!r}] + 1"
                    )
        else:
            if self.leader_id == self.id:
                raise InvariantViolation("non-leader cannot name itself leader_id")
            if self.next_index or self.match_index:
                raise InvariantViolation(
                    "non-leaders must not retain leader replication state"
                )
            if self._heartbeat_deadline is not None:
                raise InvariantViolation(
                    "non-leaders must not have a heartbeat deadline"
                )
        if self.role is Role.CANDIDATE and self.voted_for != self.id:
            raise InvariantViolation("candidate must have voted for itself")


__all__ = ["Outgoing", "RaftNode", "Role"]
