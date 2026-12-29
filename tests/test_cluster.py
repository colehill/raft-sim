"""Tests for the deterministic cluster harness and its diagnostic checks."""

from __future__ import annotations

import unittest

from raft_sim import (
    Cluster,
    InvariantViolation,
    LogEntry,
    NotLeaderError,
    Role,
    SimulationTimeout,
)
from tests.helpers import make_cluster, make_node


class ClusterConstructionTests(unittest.TestCase):
    def test_constructor_rejects_invalid_membership_and_seed(self) -> None:
        bad_memberships = ([], ["A", "A"], ["A", ""], "ABC")
        for node_ids in bad_memberships:
            with self.subTest(node_ids=node_ids), self.assertRaises(ValueError):
                Cluster(node_ids)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            Cluster(["A", 1])  # type: ignore[list-item]
        with self.assertRaises(ValueError):
            Cluster(["A"], seed=True)

    def test_constructor_propagates_timer_and_delay_validation(self) -> None:
        with self.assertRaises(ValueError):
            make_cluster(election_timeout=(0, 10))
        with self.assertRaises(ValueError):
            make_cluster(election_timeout=(20, 10))
        with self.assertRaises(ValueError):
            make_cluster(heartbeat_interval=0)
        with self.assertRaises(ValueError):
            make_cluster(rpc_delay=0)

    def test_initial_state_and_majority_sizes(self) -> None:
        expected = {1: 1, 2: 2, 3: 2, 4: 3, 5: 3, 6: 4}
        for size, majority in expected.items():
            node_ids = tuple(chr(ord("A") + index) for index in range(size))
            with self.subTest(size=size):
                cluster = make_cluster(node_ids)
                self.assertEqual(cluster.majority, majority)
                self.assertEqual(cluster.node_ids, node_ids)
                self.assertEqual(cluster.leaders(), ())
                self.assertIsNone(cluster.leader_id())
                self.assertEqual(cluster.now, 0)
                for node in cluster.nodes.values():
                    self.assertIs(node.role, Role.FOLLOWER)
                    self.assertEqual(node.current_term, 0)


class ClusterOperationTests(unittest.TestCase):
    def test_single_node_cluster_elects_and_commits(self) -> None:
        cluster = make_cluster(("A",), seed=1)
        leader = cluster.wait_for_leader(timeout=100)
        self.assertEqual(leader, "A")
        self.assertEqual(cluster.leader_id(), "A")
        receipt = cluster.replicate("only-command")
        self.assertEqual(receipt.index, 1)
        self.assertEqual(cluster.applied_commands("A"), ("only-command",))
        self.assertEqual(cluster.node("A").commit_index, 1)
        cluster.check_invariants()

    def test_leader_id_is_none_when_partition_creates_two_leaders(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=5)
        old_leader = cluster.wait_for_leader(timeout=300)
        cluster.isolate(old_leader)
        remaining = [node_id for node_id in cluster.node_ids if node_id != old_leader]
        new_leader = cluster.wait_for_leader(among=remaining, timeout=400)
        self.assertNotEqual(old_leader, new_leader)
        self.assertEqual(len(cluster.leaders()), 2)
        self.assertIsNone(cluster.leader_id())

    def test_wait_for_leader_validates_eligible_set(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        with self.assertRaises(ValueError):
            cluster.wait_for_leader(among=[])
        with self.assertRaises(ValueError):
            cluster.wait_for_leader(among=["Z"])
        with self.assertRaises(ValueError):
            cluster.wait_for_leader(among="AB")  # type: ignore[arg-type]

    def test_advance_rejects_invalid_counts_and_zero_is_noop(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        cluster.advance(0)
        self.assertEqual(cluster.now, 0)
        for ticks in (-1, True, 1.5):
            with self.subTest(ticks=ticks), self.assertRaises(ValueError):
                cluster.advance(ticks)  # type: ignore[arg-type]

    def test_advance_until_checks_immediately_and_reports_timeout(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        cluster.advance_until(lambda: True, timeout=0, description="already true")
        self.assertEqual(cluster.now, 0)
        with self.assertRaises(SimulationTimeout) as context:
            cluster.advance_until(lambda: False, timeout=3, description="never true")
        self.assertEqual(cluster.now, 3)
        self.assertIn("never true", str(context.exception))
        self.assertIn("time=3", str(context.exception))

    def test_propose_without_unique_leader_raises(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        with self.assertRaises(NotLeaderError) as context:
            cluster.propose("write")
        self.assertEqual(context.exception.node_id, "<cluster>")
        self.assertIsNone(context.exception.leader_id)
        self.assertEqual(cluster.now, 0)

    def test_replicate_elects_leader_automatically_when_needed(self) -> None:
        cluster = make_cluster(("A", "B", "C"), seed=9)
        receipt = cluster.replicate("auto", timeout=200)
        self.assertIn(receipt.leader_id, cluster.node_ids)
        self.assertEqual(receipt.index, 1)
        cluster.advance(20)
        for node_id in cluster.node_ids:
            self.assertEqual(cluster.applied_commands(node_id), ("auto",))

    def test_replicate_many_with_no_commands_is_a_noop(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        self.assertEqual(cluster.replicate_many(()), ())
        self.assertEqual(cluster.now, 0)
        self.assertEqual(cluster.leaders(), ())

    def test_replicate_on_stale_partitioned_leader_times_out(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=5)
        leader = cluster.wait_for_leader(timeout=300)
        cluster.isolate(leader)
        cluster.advance(2)
        with self.assertRaises(SimulationTimeout) as context:
            cluster.replicate("never-commits", leader_id=leader, timeout=20)
        self.assertIn("was not committed within 20 ticks", str(context.exception))
        self.assertEqual(cluster.nodes[leader].commit_index, 0)

    def test_unknown_node_lookup_raises_key_error(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        with self.assertRaises(KeyError):
            cluster.node("Z")

    def test_describe_contains_node_and_network_state(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        cluster.wait_for_leader(timeout=200)
        report = cluster.describe()
        for node_id in cluster.node_ids:
            self.assertIn(f"{node_id}: role=", report)
        self.assertIn("topology=", report)
        self.assertIn("network=NetworkStats(", report)
        self.assertIn("commit=", report)


class ClusterInvariantCheckerTests(unittest.TestCase):
    def test_duplicate_leaders_in_the_same_term_are_detected(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        leader = cluster.wait_for_leader(timeout=200)
        cluster.advance(10)
        follower_id = next(node_id for node_id in cluster.node_ids if node_id != leader)
        follower = cluster.nodes[follower_id]
        follower.role = Role.LEADER
        follower.voted_for = follower.id
        follower.leader_id = follower.id
        follower.next_index = {
            peer: follower.log.last_index + 1 for peer in follower.peers
        }
        follower.match_index = {peer: 0 for peer in follower.peers}
        follower._heartbeat_deadline = cluster.now + 5
        with self.assertRaises(InvariantViolation) as context:
            cluster.check_invariants()
        self.assertIn("two leaders in term", str(context.exception))

    def test_log_matching_violation_is_detected(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        for node_id in ("A", "B"):
            cluster.nodes[node_id].current_term = 1
        cluster.nodes["A"].log.append(LogEntry(1, "left"))
        cluster.nodes["B"].log.append(LogEntry(1, "right"))
        with self.assertRaises(InvariantViolation) as context:
            cluster.check_invariants()
        self.assertIn("log matching violated", str(context.exception))

    def test_disagreeing_committed_entries_are_detected(self) -> None:
        cluster = make_cluster(("A", "B", "C"))
        first = cluster.nodes["A"]
        second = cluster.nodes["B"]
        first.current_term = 1
        first.log.append(LogEntry(1, "first"))
        first.commit_index = 1
        first._apply_committed()
        second.current_term = 2
        second.log.append(LogEntry(2, "second"))
        second.commit_index = 1
        second._apply_committed()
        with self.assertRaises(InvariantViolation) as context:
            cluster.check_invariants()
        self.assertIn("committed entries differ", str(context.exception))

    def test_non_monotonic_log_terms_are_detected_locally(self) -> None:
        node = make_node("A", ("B", "C"))
        node.current_term = 3
        node.log.append(LogEntry(2, "later-term"))
        node.log.append(LogEntry(1, "earlier-term"))
        with self.assertRaises(InvariantViolation) as context:
            node.check_invariants()
        self.assertIn("log terms decrease", str(context.exception))


if __name__ == "__main__":
    unittest.main()
