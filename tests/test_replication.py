"""Log-replication tests for followers, leaders, and full clusters."""

from __future__ import annotations

import unittest

from raft_sim import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    InvariantViolation,
    LogEntry,
    NotLeaderError,
    RequestVoteResponse,
    Role,
)
from tests.helpers import make_cluster, make_node


def entries(*spec: tuple[int, str]) -> tuple[LogEntry, ...]:
    return tuple(LogEntry(term, command) for term, command in spec)


def make_leader(node, term: int = 1):
    node.current_term = term
    node.role = Role.LEADER
    node.voted_for = node.id
    node.leader_id = node.id
    node.next_index = {peer: node.log.last_index + 1 for peer in node.peers}
    node.match_index = {peer: 0 for peer in node.peers}
    node._heartbeat_deadline = 1000
    return node


def elect_node(node, now: int = 10):
    node.tick(now)
    for peer in node.peers:
        node.handle_message(RequestVoteResponse(peer, node.current_term, True), now)
    if node.role is not Role.LEADER:
        raise AssertionError("node did not become leader")
    return node


def only_outgoing(messages):
    if len(messages) != 1:
        raise AssertionError(f"expected one outgoing message, got {messages!r}")
    return messages[0]


class ProposalTests(unittest.TestCase):
    def test_propose_on_follower_raises_with_known_leader(self) -> None:
        node = make_node("A", ("B", "C"))
        node.leader_id = "B"
        with self.assertRaises(NotLeaderError) as context:
            node.propose("write")
        self.assertEqual(context.exception.node_id, "A")
        self.assertEqual(context.exception.leader_id, "B")
        self.assertIn("known leader: B", str(context.exception))
        self.assertEqual(node.log.last_index, 0)

    def test_single_node_propose_commits_and_applies_immediately(self) -> None:
        node = make_node("A", (), election_timeout=(10, 10))
        elect_node(node, now=10)
        first = node.propose("one")
        second = node.propose("two")
        self.assertEqual((first.index, first.term, first.command), (1, 1, "one"))
        self.assertEqual((second.index, second.term, second.command), (2, 1, "two"))
        self.assertEqual(node.commit_index, 2)
        self.assertEqual(node.last_applied, 2)
        self.assertEqual(node.applied_commands, ("one", "two"))
        node.check_invariants()

    def test_propose_rejects_empty_command_without_mutating_log(self) -> None:
        node = make_node("A", (), election_timeout=(10, 10))
        elect_node(node, now=10)
        with self.assertRaises(ValueError):
            node.propose("")
        self.assertEqual(node.log.last_index, 0)
        self.assertEqual(node.commit_index, 0)

    def test_leader_propose_does_not_commit_without_majority(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append(LogEntry(1, "seed"))
        make_leader(node, term=1)
        receipt = node.propose("uncommitted")
        self.assertEqual(receipt.index, 2)
        self.assertEqual(node.commit_index, 0)
        self.assertEqual(node.applied_commands, ())
        node.check_invariants()

    def test_leader_dispatches_entries_per_peer_from_next_index(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(entries((1, "a"), (1, "b"), (2, "c")))
        make_leader(node, term=2)
        node.next_index["B"] = 2
        node.match_index["B"] = 1
        node.next_index["C"] = 4
        node.match_index["C"] = 3
        node.commit_index = 2
        node._apply_committed()

        outgoing = dict(node.broadcast_append_entries())
        self.assertEqual(outgoing["B"].prev_log_index, 1)
        self.assertEqual(outgoing["B"].prev_log_term, 1)
        self.assertEqual(outgoing["B"].entries, entries((1, "b"), (2, "c")))
        self.assertEqual(outgoing["B"].leader_commit, 2)
        self.assertEqual(outgoing["C"].prev_log_index, 3)
        self.assertEqual(outgoing["C"].prev_log_term, 2)
        self.assertEqual(outgoing["C"].entries, ())
        node.check_invariants()


class FollowerAppendEntriesTests(unittest.TestCase):
    def test_follower_appends_entries_and_applies_committed_prefix(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        request = AppendEntriesRequest(
            "B", 1, 0, 0, entries((1, "a"), (1, "b")), leader_commit=1
        )
        _, response = only_outgoing(node.handle_message(request, now=5))
        self.assertTrue(response.success)
        self.assertEqual(response.match_index, 2)
        self.assertEqual(response.term, 1)
        self.assertEqual(node.leader_id, "B")
        self.assertEqual(node.election_deadline, 15)
        self.assertEqual(node.log.commands(), ("a", "b"))
        self.assertEqual(node.commit_index, 1)
        self.assertEqual(node.applied_commands, ("a",))
        node.check_invariants()

    def test_follower_acknowledges_only_the_entries_in_the_request(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(entries((1, "a"), (1, "b"), (1, "c")))
        request = AppendEntriesRequest(
            "B", 1, 0, 0, entries((1, "a")), leader_commit=3
        )
        _, response = only_outgoing(node.handle_message(request, now=5))
        self.assertTrue(response.success)
        self.assertEqual(response.match_index, 1)
        self.assertEqual(node.commit_index, 1)
        self.assertEqual(node.applied_commands, ("a",))
        node.check_invariants()

    def test_missing_prev_entry_returns_next_index_conflict_hint(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.log.append_many(entries((1, "a"), (1, "b")))
        request = AppendEntriesRequest("B", 1, 3, 1, (), 0)
        _, response = only_outgoing(node.handle_message(request, now=4))
        self.assertFalse(response.success)
        self.assertEqual(response.conflict_index, 3)
        self.assertIsNone(response.conflict_term)
        self.assertEqual(node.leader_id, "B")
        self.assertEqual(node.election_deadline, 14)
        self.assertEqual(node.log.commands(), ("a", "b"))

    def test_term_mismatch_returns_first_index_of_conflicting_term(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(entries((1, "a"), (2, "b"), (2, "c"), (2, "d")))
        request = AppendEntriesRequest("B", 2, 4, 1, (), 0)
        _, response = only_outgoing(node.handle_message(request, now=5))
        self.assertFalse(response.success)
        self.assertEqual(response.conflict_term, 2)
        self.assertEqual(response.conflict_index, 2)
        self.assertEqual(node.log.commands(), ("a", "b", "c", "d"))

    def test_duplicate_entries_are_idempotent(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(entries((1, "a"), (1, "b")))
        request = AppendEntriesRequest(
            "B", 1, 0, 0, entries((1, "a"), (1, "b")), leader_commit=2
        )
        _, response = only_outgoing(node.handle_message(request, now=5))
        self.assertTrue(response.success)
        self.assertEqual(response.match_index, 2)
        self.assertEqual(node.log.last_index, 2)
        self.assertEqual(node.applied_commands, ("a", "b"))
        node.check_invariants()

    def test_conflicting_suffix_is_truncated_and_replaced(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(
            entries((1, "a"), (1, "b"), (1, "old-c"), (1, "old-d"))
        )
        request = AppendEntriesRequest(
            "B", 2, 1, 1, entries((1, "b"), (2, "new-c")), leader_commit=2
        )
        _, response = only_outgoing(node.handle_message(request, now=5))
        self.assertTrue(response.success)
        self.assertEqual(response.match_index, 3)
        self.assertEqual(response.term, 2)
        self.assertEqual(node.log.commands(), ("a", "b", "new-c"))
        self.assertEqual(node.log.entries[2], LogEntry(2, "new-c"))
        self.assertEqual(node.commit_index, 2)
        self.assertEqual(node.applied_commands, ("a", "b"))
        node.check_invariants()

    def test_overwriting_a_committed_entry_raises_invariant_violation(self) -> None:
        node = make_node("A", ("B", "C"))
        initial = AppendEntriesRequest(
            "B", 1, 0, 0, entries((1, "a"), (1, "b")), leader_commit=2
        )
        node.handle_message(initial, now=3)
        overwrite = AppendEntriesRequest(
            "B", 2, 1, 1, entries((2, "replacement")), leader_commit=2
        )
        with self.assertRaises(InvariantViolation) as context:
            node.handle_message(overwrite, now=5)
        self.assertIn("committed index 2", str(context.exception))
        self.assertEqual(node.log.commands(), ("a", "b"))

    def test_same_index_and_term_with_different_command_raises(self) -> None:
        node = make_node("A", ("B", "C"))
        first = AppendEntriesRequest("B", 1, 0, 0, entries((1, "a")), 0)
        second = AppendEntriesRequest("B", 1, 0, 0, entries((1, "different")), 0)
        node.handle_message(first, now=2)
        with self.assertRaises(InvariantViolation) as context:
            node.handle_message(second, now=3)
        self.assertIn("term 1 has two commands", str(context.exception))

    def test_commit_index_never_regresses_when_new_leader_reports_zero(self) -> None:
        node = make_node("A", ("B", "C"))
        commit = AppendEntriesRequest(
            "B", 1, 0, 0, entries((1, "a"), (1, "b")), leader_commit=2
        )
        node.handle_message(commit, now=2)
        heartbeat = AppendEntriesRequest("B", 2, 2, 1, (), leader_commit=0)
        _, response = only_outgoing(node.handle_message(heartbeat, now=5))
        self.assertTrue(response.success)
        self.assertEqual(response.term, 2)
        self.assertEqual(node.commit_index, 2)
        self.assertEqual(node.applied_commands, ("a", "b"))
        node.check_invariants()

    def test_stale_append_entries_is_rejected_without_timer_or_leader_change(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.current_term = 3
        node.leader_id = "B"
        node._election_deadline = 25
        node.log.append(LogEntry(1, "kept"))
        request = AppendEntriesRequest(
            "C", 2, 0, 0, entries((2, "ignored")), leader_commit=1
        )
        _, response = only_outgoing(node.handle_message(request, now=7))
        self.assertFalse(response.success)
        self.assertEqual(response.term, 3)
        self.assertEqual(node.leader_id, "B")
        self.assertEqual(node.election_deadline, 25)
        self.assertEqual(node.log.commands(), ("kept",))
        self.assertEqual(node.commit_index, 0)


class LeaderAcknowledgmentTests(unittest.TestCase):
    def test_unknown_response_sender_is_ignored_by_leader(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append(LogEntry(1, "entry"))
        make_leader(node, term=1)
        node.handle_message(
            AppendEntriesResponse("Z", 1, True, match_index=1), now=5
        )
        self.assertEqual(node.match_index, {"B": 0, "C": 0})
        self.assertEqual(node.next_index, {"B": 2, "C": 2})
        self.assertEqual(node.commit_index, 0)

    def test_non_leader_ignores_replication_acknowledgments(self) -> None:
        node = make_node("A", ("B", "C"))
        node.current_term = 1
        node.leader_id = "B"
        node._election_deadline = 50
        node.handle_message(
            AppendEntriesResponse("C", 1, True, match_index=5), now=5
        )
        self.assertEqual(node.commit_index, 0)
        self.assertEqual(node.next_index, {})
        self.assertEqual(node.match_index, {})
        node.check_invariants()

    def test_success_responses_advance_match_next_and_commit(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append(LogEntry(1, "one"))
        make_leader(node, term=1)

        node.handle_message(AppendEntriesResponse("B", 1, True, match_index=1), now=5)
        self.assertEqual(node.match_index["B"], 1)
        self.assertEqual(node.next_index["B"], 2)
        self.assertEqual(node.commit_index, 1)
        self.assertEqual(node.applied_commands, ("one",))

        receipt = node.propose("two")
        self.assertEqual(receipt.index, 2)
        self.assertEqual(node.commit_index, 1)
        node.handle_message(AppendEntriesResponse("C", 1, True, match_index=1), now=6)
        self.assertEqual(node.commit_index, 1)
        node.handle_message(AppendEntriesResponse("B", 1, True, match_index=2), now=7)
        self.assertEqual(node.match_index["B"], 2)
        self.assertEqual(node.next_index["B"], 3)
        self.assertEqual(node.commit_index, 2)
        self.assertEqual(node.applied_commands, ("one", "two"))

        node.handle_message(AppendEntriesResponse("B", 1, True, match_index=0), now=8)
        self.assertEqual(node.match_index["B"], 2)
        self.assertEqual(node.next_index["B"], 3)
        self.assertEqual(node.commit_index, 2)
        node.check_invariants()

    def test_stale_term_acknowledgment_is_ignored(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append(LogEntry(2, "entry"))
        make_leader(node, term=2)
        node.handle_message(AppendEntriesResponse("B", 1, True, match_index=1), now=5)
        self.assertEqual(node.match_index["B"], 0)
        self.assertEqual(node.next_index["B"], 2)
        self.assertEqual(node.commit_index, 0)

    def test_higher_term_append_entries_response_deposes_leader(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.log.append(LogEntry(1, "entry"))
        make_leader(node, term=1)
        outgoing = node.handle_message(
            AppendEntriesResponse("B", 2, True, match_index=1), now=5
        )
        self.assertEqual(outgoing, [])
        self.assertIs(node.role, Role.FOLLOWER)
        self.assertEqual(node.current_term, 2)
        self.assertIsNone(node.voted_for)
        self.assertIsNone(node.leader_id)
        self.assertEqual(node.election_deadline, 15)
        self.assertEqual(node.commit_index, 0)
        node.check_invariants()

    def test_failure_with_conflict_index_skips_missing_entries(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(entries((1, "a"), (1, "b"), (2, "c")))
        make_leader(node, term=2)
        node.next_index["B"] = 4
        response = AppendEntriesResponse(
            "B", 2, False, conflict_index=2, conflict_term=None
        )
        destination, request = only_outgoing(
            node.handle_message(response, now=5)
        )
        self.assertEqual(destination, "B")
        self.assertEqual(node.next_index["B"], 2)
        self.assertEqual(request.prev_log_index, 1)
        self.assertEqual(request.prev_log_term, 1)
        self.assertEqual(request.entries, entries((1, "b"), (2, "c")))
        node.check_invariants()

    def test_failure_with_known_conflict_term_jumps_after_leader_copy(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(
            entries((1, "a"), (2, "b"), (2, "c"), (2, "d"), (4, "current"))
        )
        make_leader(node, term=4)
        node.next_index["B"] = 6
        response = AppendEntriesResponse(
            "B", 4, False, conflict_index=2, conflict_term=2
        )
        _, request = only_outgoing(node.handle_message(response, now=5))
        self.assertEqual(node.next_index["B"], 5)
        self.assertEqual(request.prev_log_index, 4)
        self.assertEqual(request.prev_log_term, 2)
        self.assertEqual(request.entries, entries((4, "current")))

    def test_failure_with_unknown_conflict_term_uses_conflict_index(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(
            entries((1, "a"), (2, "b"), (2, "c"), (2, "d"), (4, "current"))
        )
        make_leader(node, term=4)
        node.next_index["B"] = 6
        response = AppendEntriesResponse(
            "B", 4, False, conflict_index=2, conflict_term=3
        )
        _, request = only_outgoing(node.handle_message(response, now=5))
        self.assertEqual(node.next_index["B"], 2)
        self.assertEqual(request.prev_log_index, 1)
        self.assertEqual(request.prev_log_term, 1)
        self.assertEqual(len(request.entries), 4)

    def test_failure_backtracking_never_moves_below_match_plus_one(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append_many(entries((1, "a"), (1, "b"), (1, "c"), (2, "d")))
        make_leader(node, term=2)
        node.next_index["B"] = 4
        node.match_index["B"] = 2
        response = AppendEntriesResponse(
            "B", 2, False, conflict_index=1, conflict_term=None
        )
        _, request = only_outgoing(node.handle_message(response, now=5))
        self.assertEqual(node.next_index["B"], 3)
        self.assertEqual(request.prev_log_index, 2)
        self.assertEqual(request.prev_log_term, 1)
        self.assertEqual(request.entries, entries((1, "c"), (2, "d")))

        duplicate = node.handle_message(response, now=6)
        self.assertEqual(duplicate, [])
        self.assertEqual(node.next_index["B"], 3)
        node.check_invariants()

    def test_leader_commits_old_term_entries_only_with_current_term_majority(self) -> None:
        node = make_node("A", ("B", "C", "D", "E"))
        node.log.append(LogEntry(1, "old-term"))
        make_leader(node, term=2)
        node.handle_message(AppendEntriesResponse("B", 2, True, match_index=1), now=5)
        node.handle_message(AppendEntriesResponse("C", 2, True, match_index=1), now=5)
        self.assertEqual(node.commit_index, 0)

        receipt = node.propose("current-term")
        self.assertEqual((receipt.index, receipt.term), (2, 2))
        node.handle_message(AppendEntriesResponse("B", 2, True, match_index=2), now=6)
        self.assertEqual(node.commit_index, 0)
        node.handle_message(AppendEntriesResponse("C", 2, True, match_index=2), now=6)
        self.assertEqual(node.commit_index, 2)
        self.assertEqual(node.applied_commands, ("old-term", "current-term"))
        node.check_invariants()


class ClusterReplicationTests(unittest.TestCase):
    def test_healthy_three_node_cluster_replicates_in_order(self) -> None:
        cluster = make_cluster(("A", "B", "C"), seed=11)
        leader = cluster.wait_for_leader(timeout=300)
        commands = ("set x=1", "set y=2", "set x=3", "delete y", "checkpoint")
        receipts = cluster.replicate_many(commands, leader_id=leader, timeout=100)
        self.assertEqual([receipt.index for receipt in receipts], [1, 2, 3, 4, 5])
        cluster.advance(20)
        for node_id in cluster.node_ids:
            node = cluster.nodes[node_id]
            self.assertEqual(node.log.commands(), commands)
            self.assertEqual(node.commit_index, len(commands))
            self.assertEqual(node.applied_commands, commands)
        cluster.check_invariants()

    def test_healthy_five_node_cluster_replicates_when_one_follower_lags(self) -> None:
        cluster = make_cluster(
            ("A", "B", "C", "D", "E"),
            seed=23,
            election_timeout=(60, 100),
            heartbeat_interval=5,
        )
        leader = cluster.wait_for_leader(timeout=400)
        lagging = next(node_id for node_id in cluster.node_ids if node_id != leader)
        cluster.isolate(lagging)
        cluster.advance(2)
        commands = ("one", "two", "three")
        cluster.replicate_many(commands, leader_id=leader, timeout=100)
        cluster.advance(10)
        self.assertEqual(cluster.nodes[lagging].commit_index, 0)
        self.assertEqual(cluster.nodes[lagging].applied_commands, ())
        for node_id in cluster.node_ids:
            if node_id != lagging:
                self.assertEqual(cluster.nodes[node_id].applied_commands, commands)

        cluster.heal()

        def caught_up() -> bool:
            node = cluster.nodes[lagging]
            return node.log.commands() == commands and node.applied_commands == commands

        cluster.advance_until(caught_up, timeout=500, description="lagging follower catch-up")
        cluster.advance(20)
        for node_id in cluster.node_ids:
            self.assertEqual(cluster.nodes[node_id].log.commands(), commands)
            self.assertEqual(cluster.nodes[node_id].applied_commands, commands)
        cluster.check_invariants()

    def test_duplicate_commands_are_distinct_log_entries(self) -> None:
        cluster = make_cluster(("A", "B", "C"), seed=3)
        leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("same", leader_id=leader)
        cluster.replicate("same", leader_id=leader)
        cluster.advance(20)
        for node in cluster.nodes.values():
            self.assertEqual(node.applied_commands, ("same", "same"))


if __name__ == "__main__":
    unittest.main()
