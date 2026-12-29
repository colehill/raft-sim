"""Unit tests for the index-addressed Raft log."""

from __future__ import annotations

import unittest

from raft_sim import LogEntry, RaftLog


def entries(*spec: tuple[int, str]) -> tuple[LogEntry, ...]:
    return tuple(LogEntry(term, command) for term, command in spec)


class RaftLogTests(unittest.TestCase):
    def test_empty_log_uses_documented_sentinels(self) -> None:
        log = RaftLog()
        self.assertEqual(len(log), 0)
        self.assertEqual(log.last_index, 0)
        self.assertEqual(log.last_term, 0)
        self.assertIsNone(log.last_entry)
        self.assertEqual(log.term_at(0), 0)
        self.assertEqual(log.entries, ())
        self.assertEqual(log.entries_from(1), ())
        self.assertTrue(log.matches(0, 0))
        self.assertFalse(log.matches(1, 1))

    def test_append_and_lookup_use_one_based_indices(self) -> None:
        log = RaftLog()
        first = LogEntry(1, "a")
        second = LogEntry(2, "b")
        self.assertEqual(log.append(first), 1)
        self.assertEqual(log.append(second), 2)
        self.assertEqual(len(log), 2)
        self.assertEqual(log.last_index, 2)
        self.assertEqual(log.last_term, 2)
        self.assertEqual(log.last_entry, second)
        self.assertEqual(log.entry_at(1), first)
        self.assertEqual(log.entry_at(2), second)
        self.assertEqual(log.term_at(1), 1)
        self.assertEqual(log.commands(), ("a", "b"))

    def test_invalid_lookups_raise_index_error(self) -> None:
        log = RaftLog(entries((1, "a")))
        calls = (
            lambda: log.term_at(-1),
            lambda: log.term_at(2),
            lambda: log.entry_at(0),
            lambda: log.entry_at(2),
            lambda: log.entries_from(0),
            lambda: log.entries_from(3),
            lambda: log.entries_from(1, 2),
            lambda: log.entries_from(2, 0),
        )
        for call in calls:
            with self.subTest(call=call), self.assertRaises(IndexError):
                call()

    def test_entries_from_returns_inclusive_bounded_ranges(self) -> None:
        log = RaftLog(entries((1, "a"), (1, "b"), (2, "c"), (2, "d")))
        self.assertEqual(log.entries_from(2), entries((1, "b"), (2, "c"), (2, "d")))
        self.assertEqual(log.entries_from(2, 3), entries((1, "b"), (2, "c")))
        self.assertEqual(log.entries_from(4, 4), entries((2, "d")))
        self.assertEqual(log.entries_from(5), ())
        self.assertEqual(log.entries_from(3, 2), ())

    def test_append_many_accepts_entries_and_returns_last_index(self) -> None:
        log = RaftLog()
        final_index = log.append_many(entries((1, "a"), (1, "b"), (2, "c")))
        self.assertEqual(final_index, 3)
        self.assertEqual(log.commands(), ("a", "b", "c"))

    def test_constructor_and_append_reject_non_entries(self) -> None:
        with self.assertRaises(TypeError):
            RaftLog(["not-an-entry"])  # type: ignore[list-item]
        log = RaftLog()
        with self.assertRaises(TypeError):
            log.append("not-an-entry")  # type: ignore[arg-type]

    def test_truncate_from_removes_suffix_and_is_noop_beyond_end(self) -> None:
        log = RaftLog(entries((1, "a"), (1, "b"), (2, "c")))
        self.assertEqual(log.truncate_from(4), 0)
        self.assertEqual(log.truncate_from(3), 1)
        self.assertEqual(log.commands(), ("a", "b"))
        self.assertEqual(log.truncate_from(1), 2)
        self.assertEqual(log.last_index, 0)
        with self.assertRaises(IndexError):
            log.truncate_from(0)

    def test_matches_distinguishes_term_mismatch_and_missing_index(self) -> None:
        log = RaftLog(entries((1, "a"), (2, "b")))
        self.assertTrue(log.matches(2, 2))
        self.assertFalse(log.matches(2, 1))
        self.assertFalse(log.matches(3, 2))
        self.assertFalse(log.matches(0, 1))

    def test_term_searches_support_conflict_hints(self) -> None:
        log = RaftLog(entries((1, "a"), (1, "b"), (2, "c"), (3, "d"), (3, "e")))
        self.assertEqual(log.first_index_of_term(1), 1)
        self.assertEqual(log.first_index_of_term(3), 4)
        self.assertIsNone(log.first_index_of_term(9))
        self.assertEqual(log.last_index_of_term(1), 2)
        self.assertEqual(log.last_index_of_term(3), 5)
        self.assertEqual(log.last_index_of_term(3, max_index=3), None)
        self.assertEqual(log.last_index_of_term(1, max_index=1), 1)

    def test_reappend_after_truncate_reuses_indices(self) -> None:
        log = RaftLog(entries((1, "a"), (1, "b"), (1, "stale")))
        self.assertEqual(log.truncate_from(3), 1)
        self.assertEqual(log.append(LogEntry(2, "fresh")), 3)
        self.assertEqual(log.commands(), ("a", "b", "fresh"))
        self.assertEqual(log.term_at(3), 2)


if __name__ == "__main__":
    unittest.main()
