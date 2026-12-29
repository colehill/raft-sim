"""Validation and immutability tests for protocol payloads."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
import unittest

from raft_sim import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    LogEntry,
    ProposalReceipt,
    RequestVoteRequest,
    RequestVoteResponse,
)


class MessageValidationTests(unittest.TestCase):
    def test_log_entry_accepts_valid_values_and_is_frozen(self) -> None:
        entry = LogEntry(term=2, command="set x=1")
        self.assertEqual(entry.term, 2)
        self.assertEqual(entry.command, "set x=1")
        with self.assertRaises(FrozenInstanceError):
            entry.term = 3

    def test_log_entry_rejects_invalid_term_and_command(self) -> None:
        for term in (0, -1, True, "1"):
            with self.subTest(term=term), self.assertRaises(ValueError):
                LogEntry(term=term, command="x")
        for command in ("", None, 42):
            with self.subTest(command=command), self.assertRaises(ValueError):
                LogEntry(term=1, command=command)

    def test_request_vote_request_validates_log_position(self) -> None:
        empty = RequestVoteRequest("A", 1, 0, 0)
        self.assertEqual(empty.last_log_index, 0)
        populated = RequestVoteRequest("A", 1, 3, 2)
        self.assertEqual(populated.last_log_term, 2)
        with self.assertRaises(ValueError):
            RequestVoteRequest("A", 1, 0, 1)
        with self.assertRaises(ValueError):
            RequestVoteRequest("A", 1, 1, 0)
        with self.assertRaises(ValueError):
            RequestVoteRequest("", 1, 0, 0)
        with self.assertRaises(ValueError):
            RequestVoteRequest("A", 0, 0, 0)

    def test_request_vote_response_validates_grant_type(self) -> None:
        response = RequestVoteResponse("B", 4, True)
        self.assertTrue(response.vote_granted)
        with self.assertRaises(ValueError):
            RequestVoteResponse("B", 4, 1)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            RequestVoteResponse("B", 0, False)

    def test_append_entries_request_coerces_entries_and_validates_prefix(self) -> None:
        entry = LogEntry(1, "x")
        request = AppendEntriesRequest(
            sender="A",
            term=1,
            prev_log_index=0,
            prev_log_term=0,
            entries=[entry],  # type: ignore[arg-type]
            leader_commit=0,
        )
        self.assertIsInstance(request.entries, tuple)
        self.assertEqual(request.entries, (entry,))
        with self.assertRaises(ValueError):
            AppendEntriesRequest("A", 1, 0, 1, (), 0)
        with self.assertRaises(ValueError):
            AppendEntriesRequest("A", 1, 1, 0, (), 0)
        with self.assertRaises(ValueError):
            AppendEntriesRequest("A", 1, 0, 0, (), -1)
        with self.assertRaises(ValueError):
            AppendEntriesRequest(
                "A", 1, 0, 0, ("not-an-entry",), 0  # type: ignore[arg-type]
            )
        with self.assertRaises(ValueError):
            AppendEntriesRequest("A", 1, 0, 0, (LogEntry(2, "future"),), 0)
        with self.assertRaises(ValueError):
            AppendEntriesRequest(
                "A", 3, 1, 2, (LogEntry(1, "backwards"),), 0
            )

    def test_append_entries_response_validates_conflict_hints(self) -> None:
        success = AppendEntriesResponse("B", 1, True, match_index=3)
        self.assertEqual(success.match_index, 3)
        failure = AppendEntriesResponse(
            "B", 2, False, conflict_index=2, conflict_term=1
        )
        self.assertEqual(failure.conflict_index, 2)
        self.assertEqual(failure.conflict_term, 1)
        with self.assertRaises(ValueError):
            AppendEntriesResponse("B", 1, False, match_index=-1)
        with self.assertRaises(ValueError):
            AppendEntriesResponse("B", 1, False, conflict_index=0)
        with self.assertRaises(ValueError):
            AppendEntriesResponse("B", 1, False, conflict_term=0)
        with self.assertRaises(ValueError):
            AppendEntriesResponse("B", 1, "yes")  # type: ignore[arg-type]

    def test_append_entries_accepts_nondecreasing_terms_not_above_rpc_term(self) -> None:
        request = AppendEntriesRequest(
            "A",
            term=3,
            prev_log_index=2,
            prev_log_term=1,
            entries=(
                LogEntry(1, "same-term"),
                LogEntry(2, "middle"),
                LogEntry(3, "current"),
            ),
            leader_commit=2,
        )
        self.assertEqual([entry.term for entry in request.entries], [1, 2, 3])

    def test_proposal_receipt_validates_fields(self) -> None:
        receipt = ProposalReceipt("A", 2, 1, "x")
        self.assertEqual(receipt.index, 2)
        for args in (("", 1, 1, "x"), ("A", 0, 1, "x"), ("A", 1, 0, "x"), ("A", 1, 1, "")):
            with self.subTest(args=args), self.assertRaises(ValueError):
                ProposalReceipt(*args)


if __name__ == "__main__":
    unittest.main()
