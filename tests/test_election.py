"""Leader-election tests for individual nodes and full clusters."""

from __future__ import annotations

import unittest

from raft_sim import (
    AppendEntriesRequest,
    LogEntry,
    RequestVoteRequest,
    RequestVoteResponse,
    Role,
    SimulationTimeout,
)
from tests.helpers import make_cluster, make_node


def single_response(messages):
    if len(messages) != 1:
        raise AssertionError(f"expected one outgoing message, got {messages!r}")
    return messages[0]


def elect_node(node, now: int = 10):
    node.tick(now)
    for peer in node.peers:
        node.handle_message(RequestVoteResponse(peer, node.current_term, True), now)
    if node.role is not Role.LEADER:
        raise AssertionError("node did not become leader")
    return node


class ElectionTimerTests(unittest.TestCase):
    def test_constructor_rejects_invalid_peers_and_timers(self) -> None:
        with self.assertRaises(ValueError):
            make_node("A", ("A", "B"))
        with self.assertRaises(ValueError):
            make_node("A", ("B", "B"))
        with self.assertRaises(ValueError):
            make_node("A", ("", "B"))
        with self.assertRaises(ValueError):
            make_node("A", ("B",), election_timeout=(0, 10))
        with self.assertRaises(ValueError):
            make_node("A", ("B",), election_timeout=(10, 5))
        with self.assertRaises(ValueError):
            make_node("A", ("B",), heartbeat_interval=0)
        with self.assertRaises(ValueError):
            make_node("A", ("B",), initial_time=-1)

    def test_message_dispatch_rejects_negative_time_and_unknown_payloads(self) -> None:
        node = make_node("A", ("B", "C"))
        with self.assertRaises(ValueError):
            node.handle_message(RequestVoteRequest("B", 1, 0, 0), now=-1)
        with self.assertRaises(TypeError):
            node.handle_message(object(), now=0)  # type: ignore[arg-type]

    def test_new_node_starts_as_follower_with_bounded_deadline(self) -> None:
        node = make_node(
            "A", ("B", "C"), election_timeout=(10, 20), initial_time=5
        )
        self.assertIs(node.role, Role.FOLLOWER)
        self.assertEqual(node.current_term, 0)
        self.assertIsNone(node.voted_for)
        self.assertIsNone(node.leader_id)
        self.assertIsNone(node.heartbeat_deadline)
        self.assertEqual(node.cluster_size, 3)
        self.assertEqual(node.majority, 2)
        self.assertGreaterEqual(node.election_deadline, 15)
        self.assertLessEqual(node.election_deadline, 25)
        node.check_invariants()

    def test_tick_before_deadline_is_quiet_then_starts_election(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        self.assertEqual(node.tick(9), [])
        outgoing = node.tick(10)
        self.assertEqual([destination for destination, _ in outgoing], ["B", "C"])
        self.assertIs(node.role, Role.CANDIDATE)
        self.assertEqual(node.current_term, 1)
        self.assertEqual(node.voted_for, "A")
        self.assertEqual(node.votes_granted, 1)
        self.assertIsNone(node.leader_id)
        self.assertEqual(node.election_deadline, 20)
        for _, request in outgoing:
            self.assertIsInstance(request, RequestVoteRequest)
            self.assertEqual(request.sender, "A")
            self.assertEqual(request.term, 1)
            self.assertEqual(request.last_log_index, 0)
            self.assertEqual(request.last_log_term, 0)
        node.check_invariants()

    def test_start_election_advertises_latest_log_position(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.log.append(LogEntry(1, "first"))
        node.log.append(LogEntry(2, "second"))
        outgoing = node.tick(10)
        for _, request in outgoing:
            self.assertEqual(request.last_log_index, 2)
            self.assertEqual(request.last_log_term, 2)

    def test_single_node_wins_immediately_without_rpc(self) -> None:
        node = make_node("A", (), election_timeout=(10, 10), heartbeat_interval=3)
        outgoing = node.tick(10)
        self.assertEqual(outgoing, [])
        self.assertIs(node.role, Role.LEADER)
        self.assertEqual(node.current_term, 1)
        self.assertEqual(node.leader_id, "A")
        self.assertEqual(node.next_index, {})
        self.assertEqual(node.match_index, {})
        self.assertEqual(node.heartbeat_deadline, 13)
        node.check_invariants()


class VoteHandlingTests(unittest.TestCase):
    def test_candidate_wins_after_strict_majority_votes(self) -> None:
        node = make_node(
            "A",
            ("B", "C", "D", "E"),
            election_timeout=(10, 10),
            heartbeat_interval=3,
        )
        node.tick(10)
        self.assertEqual(
            node.handle_message(RequestVoteResponse("B", 1, True), now=10), []
        )
        self.assertIs(node.role, Role.CANDIDATE)
        self.assertEqual(node.votes_granted, 2)

        outgoing = node.handle_message(RequestVoteResponse("C", 1, True), now=10)
        self.assertIs(node.role, Role.LEADER)
        self.assertEqual(node.leader_id, "A")
        self.assertEqual(node.next_index, {"B": 1, "C": 1, "D": 1, "E": 1})
        self.assertEqual(node.match_index, {"B": 0, "C": 0, "D": 0, "E": 0})
        self.assertEqual(node.heartbeat_deadline, 13)
        self.assertEqual(len(outgoing), 4)
        for destination, message in outgoing:
            self.assertIsInstance(message, AppendEntriesRequest)
            self.assertEqual(message.sender, "A")
            self.assertEqual(message.term, 1)
            self.assertEqual(message.prev_log_index, 0)
            self.assertEqual(message.entries, ())
            self.assertIn(destination, node.peers)
        node.check_invariants()

    def test_candidate_ignores_duplicate_denied_and_unknown_votes(self) -> None:
        node = make_node(
            "A", ("B", "C", "D", "E"), election_timeout=(10, 10)
        )
        node.tick(10)
        node.handle_message(RequestVoteResponse("B", 1, False), now=10)
        node.handle_message(RequestVoteResponse("C", 1, True), now=10)
        node.handle_message(RequestVoteResponse("C", 1, True), now=10)
        node.handle_message(RequestVoteResponse("Z", 1, True), now=10)
        self.assertIs(node.role, Role.CANDIDATE)
        self.assertEqual(node.votes_granted, 2)
        outgoing = node.handle_message(RequestVoteResponse("D", 1, True), now=10)
        self.assertIs(node.role, Role.LEADER)
        self.assertEqual(len(outgoing), 4)

    def test_candidate_ignores_vote_response_from_an_older_term(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.tick(10)
        node.tick(20)
        self.assertIs(node.role, Role.CANDIDATE)
        self.assertEqual(node.current_term, 2)
        outgoing = node.handle_message(RequestVoteResponse("B", 1, True), now=20)
        self.assertEqual(outgoing, [])
        self.assertEqual(node.votes_granted, 1)
        outgoing = node.handle_message(RequestVoteResponse("B", 2, True), now=20)
        self.assertIs(node.role, Role.LEADER)
        self.assertEqual(len(outgoing), 2)

    def test_candidate_steps_down_on_higher_term_vote_response(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.tick(10)
        outgoing = node.handle_message(RequestVoteResponse("B", 2, True), now=10)
        self.assertEqual(outgoing, [])
        self.assertIs(node.role, Role.FOLLOWER)
        self.assertEqual(node.current_term, 2)
        self.assertIsNone(node.voted_for)
        self.assertIsNone(node.leader_id)
        self.assertEqual(node.election_deadline, 20)
        node.check_invariants()

    def test_vote_requires_candidate_log_to_be_at_least_as_up_to_date(self) -> None:
        cases = (
            (1, 5, 3, False),
            (2, 1, 3, False),
            (2, 2, 3, True),
            (3, 1, 3, True),
        )
        for candidate_term, candidate_index, request_term, expected in cases:
            with self.subTest(
                candidate_term=candidate_term,
                candidate_index=candidate_index,
                request_term=request_term,
            ):
                node = make_node("A", ("B", "C"))
                node.log.append(LogEntry(1, "one"))
                node.log.append(LogEntry(2, "two"))
                request = RequestVoteRequest(
                    "B", request_term, candidate_index, candidate_term
                )
                _, response = single_response(node.handle_message(request, now=5))
                self.assertEqual(response.vote_granted, expected)
                self.assertEqual(response.term, request_term)
                if expected:
                    self.assertEqual(node.voted_for, "B")

    def test_higher_last_log_term_beats_a_longer_stale_log(self) -> None:
        node = make_node("A", ("B", "C"))
        node.log.append(LogEntry(1, "one"))
        node.log.append(LogEntry(1, "two"))
        request = RequestVoteRequest("B", 2, 1, 2)
        _, response = single_response(node.handle_message(request, now=5))
        self.assertTrue(response.vote_granted)

    def test_one_vote_per_term_and_duplicate_grant_resets_timer(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        request = RequestVoteRequest("B", 1, 0, 0)
        node.handle_message(request, now=3)
        self.assertEqual(node.voted_for, "B")
        self.assertEqual(node.election_deadline, 13)

        node.handle_message(request, now=5)
        self.assertEqual(node.election_deadline, 15)
        _, denied = single_response(
            node.handle_message(RequestVoteRequest("C", 1, 0, 0), now=6)
        )
        self.assertFalse(denied.vote_granted)
        self.assertEqual(node.voted_for, "B")
        self.assertEqual(node.election_deadline, 15)

    def test_stale_request_vote_is_rejected_without_changing_timers(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.current_term = 3
        node.voted_for = "B"
        node._election_deadline = 25
        _, response = single_response(
            node.handle_message(RequestVoteRequest("C", 2, 0, 0), now=7)
        )
        self.assertFalse(response.vote_granted)
        self.assertEqual(response.term, 3)
        self.assertEqual(node.current_term, 3)
        self.assertEqual(node.voted_for, "B")
        self.assertEqual(node.election_deadline, 25)

    def test_denied_higher_term_vote_updates_term_but_does_not_reset_timer(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.current_term = 3
        node.log.append(LogEntry(3, "fresh"))
        node._election_deadline = 25
        request = RequestVoteRequest("B", 4, 1, 1)
        _, response = single_response(node.handle_message(request, now=7))
        self.assertFalse(response.vote_granted)
        self.assertEqual(node.current_term, 4)
        self.assertEqual(node.voted_for, None)
        self.assertEqual(node.election_deadline, 25)
        self.assertIs(node.role, Role.FOLLOWER)
        node.check_invariants()

    def test_higher_term_request_vote_forces_leader_to_step_down_and_vote(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        elect_node(node, now=10)
        request = RequestVoteRequest("B", 2, 0, 0)
        outgoing = node.handle_message(request, now=20)
        destination, response = single_response(outgoing)
        self.assertEqual(destination, "B")
        self.assertTrue(response.vote_granted)
        self.assertEqual(response.term, 2)
        self.assertIs(node.role, Role.FOLLOWER)
        self.assertEqual(node.current_term, 2)
        self.assertEqual(node.voted_for, "B")
        self.assertIsNone(node.leader_id)
        self.assertIsNone(node.heartbeat_deadline)
        self.assertEqual(node.election_deadline, 30)
        node.check_invariants()


class ElectionRoleTransitionTests(unittest.TestCase):
    def test_candidate_converts_to_follower_on_same_term_append_entries(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        node.tick(10)
        request = AppendEntriesRequest("B", 1, 0, 0, (), 0)
        destination, response = single_response(
            node.handle_message(request, now=15)
        )
        self.assertEqual(destination, "B")
        self.assertTrue(response.success)
        self.assertIs(node.role, Role.FOLLOWER)
        self.assertEqual(node.current_term, 1)
        self.assertEqual(node.voted_for, "A")
        self.assertEqual(node.leader_id, "B")
        self.assertEqual(node.election_deadline, 25)
        node.check_invariants()

    def test_leader_rejects_same_term_append_entries_from_another_leader(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        elect_node(node, now=10)
        request = AppendEntriesRequest("B", 1, 0, 0, (), 0)
        _, response = single_response(node.handle_message(request, now=12))
        self.assertFalse(response.success)
        self.assertEqual(response.term, 1)
        self.assertIs(node.role, Role.LEADER)
        self.assertEqual(node.leader_id, "A")
        self.assertEqual(node.heartbeat_deadline, 13)

    def test_leader_steps_down_and_processes_higher_term_append_entries(self) -> None:
        node = make_node("A", ("B", "C"), election_timeout=(10, 10))
        elect_node(node, now=10)
        request = AppendEntriesRequest(
            "B", 2, 0, 0, (LogEntry(2, "new-leader"),), 1
        )
        _, response = single_response(node.handle_message(request, now=20))
        self.assertTrue(response.success)
        self.assertEqual(response.term, 2)
        self.assertIs(node.role, Role.FOLLOWER)
        self.assertEqual(node.current_term, 2)
        self.assertIsNone(node.voted_for)
        self.assertEqual(node.leader_id, "B")
        self.assertEqual(node.commit_index, 1)
        self.assertEqual(node.applied_commands, ("new-leader",))
        self.assertEqual(node.election_deadline, 30)
        node.check_invariants()

    def test_leader_sends_heartbeats_on_interval_and_never_times_out(self) -> None:
        node = make_node(
            "A", ("B", "C"), election_timeout=(10, 10), heartbeat_interval=3
        )
        elect_node(node, now=10)
        self.assertEqual(node.tick(12), [])
        heartbeat = node.tick(13)
        self.assertEqual(len(heartbeat), 2)
        self.assertEqual(node.heartbeat_deadline, 16)
        self.assertEqual(node.tick(14), [])
        self.assertEqual(node.tick(15), [])
        self.assertEqual(len(node.tick(16)), 2)
        self.assertEqual(len(node.tick(100)), 2)
        self.assertEqual(node.heartbeat_deadline, 103)
        self.assertIs(node.role, Role.LEADER)
        self.assertEqual(node.current_term, 1)


class ClusterElectionTests(unittest.TestCase):
    def test_cluster_elects_one_stable_leader(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=11)
        self.assertEqual(cluster.leaders(), ())
        leader = cluster.wait_for_leader(timeout=300)
        leader_term = cluster.nodes[leader].current_term
        self.assertGreaterEqual(leader_term, 1)
        self.assertEqual(cluster.leaders(), (leader,))
        cluster.advance(10)
        for node_id in cluster.node_ids:
            node = cluster.nodes[node_id]
            self.assertEqual(node.current_term, leader_term)
            self.assertEqual(node.leader_id, leader)
        cluster.advance(250)
        self.assertEqual(cluster.leaders(), (leader,))
        self.assertEqual(cluster.nodes[leader].current_term, leader_term)
        for node in cluster.nodes.values():
            self.assertEqual(node.current_term, leader_term)
        cluster.check_invariants()

    def test_groups_without_a_majority_cannot_elect_a_leader(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D"), seed=4)
        cluster.partition({"A", "B"}, {"C", "D"})
        cluster.advance(300)
        self.assertEqual(cluster.leaders(), ())
        cluster.check_invariants()
        cluster.heal()
        leader = cluster.wait_for_leader(timeout=400)
        self.assertIn(leader, cluster.node_ids)
        self.assertEqual(cluster.leaders(), (leader,))

    def test_wait_for_leader_timeout_includes_diagnostics(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D"), seed=4)
        cluster.partition({"A", "B"}, {"C", "D"})
        with self.assertRaises(SimulationTimeout) as context:
            cluster.wait_for_leader(timeout=40)
        message = str(context.exception)
        self.assertIn("timed out after 40 ticks", message)
        self.assertIn("topology=", message)
        self.assertIn("role=", message)


if __name__ == "__main__":
    unittest.main()
