"""A small, index-addressed Raft log implementation.

The log is a zero-based Python list exposed through one-based Raft indices.
Index ``0`` is a permanent sentinel representing the empty prefix and always
has term ``0``. Real entries occupy indices ``1..last_index``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Optional

from .messages import LogEntry


@dataclass(frozen=True, slots=True)
class AppliedEntry:
    """A committed entry after it has been applied to the state machine."""

    index: int
    term: int
    command: str


class RaftLog:
    """One-based replicated log with the mutations needed by Raft.

    The class deliberately does not know about commit indices or applied
    state. It only enforces structural log operations: lookup, append,
    suffix truncation, and term searches used by conflict repair.
    """

    __slots__ = ("_entries",)

    def __init__(self, entries: Iterable[LogEntry] = ()) -> None:
        materialized = list(entries)
        for entry in materialized:
            if not isinstance(entry, LogEntry):
                raise TypeError("RaftLog entries must be LogEntry instances")
        self._entries: list[LogEntry] = materialized

    @property
    def entries(self) -> tuple[LogEntry, ...]:
        """Return an immutable view of all entries in index order."""

        return tuple(self._entries)

    @property
    def last_index(self) -> int:
        """Return the one-based index of the final entry, or 0 when empty."""

        return len(self._entries)

    @property
    def last_term(self) -> int:
        """Return the final entry's term, or 0 when the log is empty."""

        return self._entries[-1].term if self._entries else 0

    @property
    def last_entry(self) -> Optional[LogEntry]:
        """Return the final entry, or ``None`` when the log is empty."""

        return self._entries[-1] if self._entries else None

    def __len__(self) -> int:
        return len(self._entries)

    def contains(self, index: int) -> bool:
        """Return whether ``index`` is an existing log index."""

        return 1 <= index <= self.last_index

    def term_at(self, index: int) -> int:
        """Return the term at ``index``; index 0 is the empty-prefix sentinel."""

        if index == 0:
            return 0
        if not 1 <= index <= self.last_index:
            raise IndexError(f"log index {index} out of range 0..{self.last_index}")
        return self._entries[index - 1].term

    def entry_at(self, index: int) -> LogEntry:
        """Return the entry at one-based ``index``."""

        if not 1 <= index <= self.last_index:
            raise IndexError(f"log index {index} out of range 1..{self.last_index}")
        return self._entries[index - 1]

    def entries_from(
        self, start_index: int, end_index: int | None = None
    ) -> tuple[LogEntry, ...]:
        """Return entries from ``start_index`` through ``end_index`` inclusive.

        With ``end_index=None`` the suffix through ``last_index`` is returned.
        ``start_index == last_index + 1`` is valid and yields an empty tuple,
        which is convenient when constructing an ``AppendEntries`` heartbeat
        from an up-to-date leader.
        """

        last = self.last_index
        if start_index < 1 or start_index > last + 1:
            raise IndexError(
                f"start index {start_index} out of range 1..{last + 1}"
            )
        if end_index is None:
            if start_index == last + 1:
                return ()
            return tuple(self._entries[start_index - 1 :])
        if end_index < start_index - 1 or end_index > last:
            raise IndexError(
                f"end index {end_index} out of range {start_index - 1}..{last}"
            )
        if end_index < start_index:
            return ()
        return tuple(self._entries[start_index - 1 : end_index])

    def append(self, entry: LogEntry) -> int:
        """Append one entry and return its new one-based index."""

        if not isinstance(entry, LogEntry):
            raise TypeError("entry must be a LogEntry")
        self._entries.append(entry)
        return len(self._entries)

    def append_many(self, entries: Iterable[LogEntry]) -> int:
        """Append several entries in order and return the final index."""

        for entry in entries:
            self.append(entry)
        return self.last_index

    def truncate_from(self, index: int) -> int:
        """Delete ``index`` and every later entry, returning the count removed.

        Truncating at or beyond ``last_index + 1`` is a no-op.
        """

        if index < 1:
            raise IndexError("truncate index must be >= 1")
        if index > self.last_index:
            return 0
        removed = self.last_index - index + 1
        del self._entries[index - 1 :]
        return removed

    def matches(self, index: int, term: int) -> bool:
        """Return whether the log contains ``index`` with exactly ``term``."""

        if index == 0:
            return term == 0
        return 1 <= index <= self.last_index and self._entries[index - 1].term == term

    def first_index_of_term(self, term: int) -> Optional[int]:
        """Return the first one-based index whose entry has ``term``."""

        for index, entry in enumerate(self._entries, start=1):
            if entry.term == term:
                return index
        return None

    def last_index_of_term(
        self, term: int, max_index: int | None = None
    ) -> Optional[int]:
        """Return the last index <= ``max_index`` whose entry has ``term``."""

        upper = self.last_index if max_index is None else min(max_index, self.last_index)
        for index in range(upper, 0, -1):
            if self._entries[index - 1].term == term:
                return index
        return None

    def commands(self) -> tuple[str, ...]:
        """Return commands in log order, including uncommitted entries."""

        return tuple(entry.command for entry in self._entries)


__all__ = ["AppliedEntry", "RaftLog"]
