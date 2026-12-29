"""Network-partition and healing scenarios for full Raft clusters."""

from __future__ import annotations

import unittest

from raft_sim import Cluster, Role
from tests.helpers import make_cluster


def wait_for_commands(
    cluster: Cluster,
    expected: tuple[str, ...],
    *,
    timeout: int = 600,
) -> None:
    wanted = tuple(expected)

    def converged() -> bool:
        for node_id in cluster.node_ids:
            node = cluster.nodes[node_id]
            if node.log.commands() != wanted:
                return False
            if node.applied_commands != wanted:
                return False
            if node.commit_index != len(wanted):
                return False
        return True

    cluster.advance_until(
        converged,
        timeout=timeout,
        description=f"all nodes to apply {wanted!r}",
    )


def finish_old_term_backlog(
    cluster: Cluster,
    *,
    committed: tuple[str, ...] = ("base",),
    blocked: str = "blocked",
    marker: str = "commit-marker",
) -> None:
    """Verify current-term commit gating and then commit an old-term entry."""

    before = tuple(committed)
    with_blocked = before + (blocked,)

    def replicated() -> bool:
        return len(cluster.leaders()) == 1 and all(
            cluster.nodes[node_id].log.commands() == with_blocked
            for node_id in cluster.node_ids
        )

    cluster.advance_until(
        replicated,
        timeout=500,
        description="old-term entry to replicate after heal",
    )
    for node_id in cluster.node_ids:
        node = cluster.nodes[node_id]
        if node.commit_index != len(before) or node.applied_commands != before:
            raise AssertionError(
                f"old-term entry committed before a current-term entry on "
                f"{node_id}: {cluster.describe()}"
            )
    cluster.check_invariants()

    leader = cluster.wait_for_leader(timeout=400)
    cluster.replicate(marker, leader_id=leader, timeout=200)
    wait_for_commands(cluster, with_blocked + (marker,))
    cluster.check_invariants()


class PartitionFailoverTests(unittest.TestCase):
    def test_isolated_leader_cannot_commit_and_majority_elects_new_leader(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=5)
        old_leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("base", leader_id=old_leader)
        cluster.advance(10)
        old_term = cluster.nodes[old_leader].current_term

        cluster.isolate(old_leader)
        cluster.advance(2)
        stale_receipt = cluster.propose(
            "stale-from-minority", leader_id=old_leader
        )
        self.assertEqual(stale_receipt.term, old_term)
        self.assertEqual(cluster.nodes[old_leader].commit_index, 1)

        rest = [node_id for node_id in cluster.node_ids if node_id != old_leader]
        new_leader = cluster.wait_for_leader(among=rest, timeout=400)
        self.assertNotEqual(new_leader, old_leader)
        self.assertGreater(
            cluster.nodes[new_leader].current_term, old_term
        )
        self.assertEqual(set(cluster.leaders()), {old_leader, new_leader})
        leader_terms = {
            cluster.nodes[node_id].current_term: node_id
            for node_id in cluster.leaders()
        }
        self.assertEqual(len(leader_terms), 2)

        cluster.replicate("majority-entry", leader_id=new_leader)
        cluster.advance(20)
        self.assertEqual(cluster.nodes[old_leader].commit_index, 1)
        self.assertEqual(
            cluster.nodes[old_leader].applied_commands, ("base",)
        )
        self.assertIn(
            "stale-from-minority", cluster.nodes[old_leader].log.commands()
        )
        self.assertGreater(cluster.network_stats.dropped_by_partition, 0)
        cluster.check_invariants()

        cluster.heal()
        wait_for_commands(cluster, ("base", "majority-entry"))
        survivor = cluster.wait_for_leader(timeout=400)
        self.assertEqual(cluster.leaders(), (survivor,))
        for node_id in cluster.node_ids:
            self.assertNotIn(
                "stale-from-minority", cluster.nodes[node_id].log.commands()
            )
        cluster.check_invariants()

    def test_minority_clique_cannot_commit_and_its_log_is_truncated(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=23)
        old_leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("base", leader_id=old_leader)
        cluster.advance(10)

        ally = next(node_id for node_id in cluster.node_ids if node_id != old_leader)
        minority = {old_leader, ally}
        majority = set(cluster.node_ids) - minority
        cluster.partition(minority, majority)
        cluster.advance(3)

        cluster.propose("stale-1", leader_id=old_leader)
        cluster.propose("stale-2", leader_id=old_leader)
        cluster.advance(20)
        for node_id in minority:
            node = cluster.nodes[node_id]
            self.assertEqual(node.commit_index, 1)
            self.assertEqual(node.applied_commands, ("base",))
            self.assertEqual(
                node.log.commands(), ("base", "stale-1", "stale-2")
            )

        new_leader = cluster.wait_for_leader(among=majority, timeout=400)
        self.assertNotIn(new_leader, minority)
        cluster.replicate("real-1", leader_id=new_leader)
        cluster.replicate("real-2", leader_id=new_leader)
        cluster.advance(20)
        self.assertEqual(
            cluster.nodes[new_leader].applied_commands,
            ("base", "real-1", "real-2"),
        )
        for node_id in minority:
            self.assertEqual(cluster.nodes[node_id].commit_index, 1)
        cluster.check_invariants()

        cluster.heal()
        wait_for_commands(cluster, ("base", "real-1", "real-2"))
        cluster.wait_for_leader(timeout=400)
        for node_id in cluster.node_ids:
            node = cluster.nodes[node_id]
            self.assertEqual(node.log.commands(), ("base", "real-1", "real-2"))
            self.assertNotIn("stale-1", node.applied_commands)
            self.assertNotIn("stale-2", node.applied_commands)
        cluster.check_invariants()

    def test_exact_majority_commits_while_two_isolated_followers_lag(self) -> None:
        cluster = make_cluster(
            ("A", "B", "C", "D", "E"),
            seed=31,
            election_timeout=(60, 100),
        )
        leader = cluster.wait_for_leader(timeout=400)
        others = [node_id for node_id in cluster.node_ids if node_id != leader]
        active_followers = set(others[:2])
        isolated = set(others[2:])
        active_group = {leader, *active_followers}
        cluster.partition(active_group, isolated)
        cluster.advance(2)

        commands = ("one", "two", "three")
        for command in commands:
            cluster.replicate(command, leader_id=leader, timeout=100)
        cluster.advance(10)
        for node_id in active_group:
            self.assertEqual(cluster.nodes[node_id].applied_commands, commands)
        for node_id in isolated:
            self.assertEqual(cluster.nodes[node_id].applied_commands, ())
            self.assertEqual(cluster.nodes[node_id].log.last_index, 0)
        self.assertEqual(cluster.leaders(), (leader,))
        cluster.check_invariants()

        cluster.heal()
        wait_for_commands(cluster, commands)
        cluster.wait_for_leader(timeout=400)
        cluster.check_invariants()


class QuorumLossTests(unittest.TestCase):
    def test_two_node_cluster_blocks_commit_until_link_heals(self) -> None:
        cluster = make_cluster(
            ("A", "B"), seed=17, election_timeout=(50, 80)
        )
        leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("base", leader_id=leader)
        cluster.advance(20)
        follower = next(node_id for node_id in cluster.node_ids if node_id != leader)

        cluster.isolate(follower)
        cluster.advance(2)
        blocked = cluster.propose("blocked", leader_id=leader)
        self.assertEqual(blocked.term, cluster.nodes[leader].current_term)
        cluster.advance(30)
        self.assertEqual(cluster.nodes[leader].commit_index, 1)
        self.assertEqual(cluster.leaders(), (leader,))
        cluster.check_invariants()

        cluster.heal()
        finish_old_term_backlog(cluster)

    def test_four_node_partition_without_three_votes_cannot_elect_or_commit(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D"), seed=13)
        leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("base", leader_id=leader)
        cluster.advance(10)
        ally = next(node_id for node_id in cluster.node_ids if node_id != leader)
        other_two = set(cluster.node_ids) - {leader, ally}

        cluster.partition({leader, ally}, other_two)
        cluster.advance(3)
        cluster.propose("blocked", leader_id=leader)
        cluster.advance(150)
        self.assertEqual(cluster.nodes[leader].commit_index, 1)
        self.assertEqual(cluster.leaders(), (leader,))
        for node_id in other_two:
            self.assertIsNot(cluster.nodes[node_id].role, Role.LEADER)
        cluster.check_invariants()

        cluster.heal()
        finish_old_term_backlog(cluster)


class HealingAndRepeatedFailoverTests(unittest.TestCase):
    def test_stale_isolated_follower_with_higher_term_eventually_catches_up(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=41)
        leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("seed", leader_id=leader)
        cluster.advance(10)
        stale = next(node_id for node_id in cluster.node_ids if node_id != leader)

        cluster.isolate(stale)
        cluster.advance(250)
        self.assertGreater(
            cluster.nodes[stale].current_term,
            cluster.nodes[leader].current_term,
        )
        self.assertIs(cluster.nodes[leader].role, Role.LEADER)
        cluster.replicate("committed-while-split", leader_id=leader)
        cluster.advance(10)
        self.assertEqual(
            cluster.nodes[leader].applied_commands,
            ("seed", "committed-while-split"),
        )
        cluster.check_invariants()

        cluster.heal()
        wait_for_commands(cluster, ("seed", "committed-while-split"))
        cluster.wait_for_leader(timeout=500)
        for node_id in cluster.node_ids:
            self.assertEqual(
                cluster.nodes[node_id].applied_commands,
                ("seed", "committed-while-split"),
            )
        cluster.check_invariants()

    def test_repeated_leader_isolation_preserves_every_committed_entry(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=73)
        first_leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("base", leader_id=first_leader)
        cluster.advance(10)
        expected = ["base"]

        for cycle in range(3):
            leader = cluster.wait_for_leader(timeout=500)
            leader_term = cluster.nodes[leader].current_term
            cluster.isolate(leader)
            cluster.advance(2)
            remaining = [node_id for node_id in cluster.node_ids if node_id != leader]
            replacement = cluster.wait_for_leader(among=remaining, timeout=500)
            self.assertGreater(
                cluster.nodes[replacement].current_term, leader_term
            )
            isolated_command = f"isolated-{cycle}"
            cluster.replicate(isolated_command, leader_id=replacement, timeout=200)
            expected.append(isolated_command)
            cluster.advance(15)
            self.assertNotIn(
                isolated_command,
                cluster.nodes[leader].applied_commands,
            )
            cluster.check_invariants()

            cluster.heal()
            wait_for_commands(cluster, tuple(expected))
            cluster.advance(20)
            cluster.check_invariants()

        cluster.wait_for_leader(timeout=500)
        self.assertEqual(
            tuple(expected),
            cluster.nodes[cluster.node_ids[0]].applied_commands,
        )
        for node_id in cluster.node_ids:
            self.assertEqual(
                cluster.nodes[node_id].applied_commands, tuple(expected)
            )


if __name__ == "__main__":
    unittest.main()
