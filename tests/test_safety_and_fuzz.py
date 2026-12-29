"""Safety properties, deterministic replay, and randomized partition fuzzing."""

from __future__ import annotations

import random
import unittest

from raft_sim import Cluster, Role
from tests.helpers import make_cluster


NodeProgress = tuple[int, int, tuple[str, ...]]


def snapshot(cluster: Cluster) -> tuple[tuple[str, NodeProgress], ...]:
    """Capture monotonic per-node progress for deterministic replay checks."""

    progress: list[tuple[str, NodeProgress]] = []
    for node_id in cluster.node_ids:
        node = cluster.nodes[node_id]
        progress.append(
            (node_id, (node.current_term, node.commit_index, node.applied_commands))
        )
    return tuple(progress)


def assert_commit_quorum(test: unittest.TestCase, cluster: Cluster) -> None:
    """Every committed entry must still be present on a strict majority."""

    for node in cluster.nodes.values():
        for index in range(1, node.commit_index + 1):
            committed_entry = node.log.entry_at(index)
            holders = sum(
                1
                for candidate in cluster.nodes.values()
                if candidate.log.last_index >= index
                and candidate.log.entry_at(index) == committed_entry
            )
            test.assertGreaterEqual(
                holders,
                cluster.majority,
                msg=(
                    f"committed entry {committed_entry!r} at index {index} "
                    f"is held by only {holders} nodes\n{cluster.describe()}"
                ),
            )


def run_replay_scenario(seed: int):
    cluster = make_cluster(
        ("A", "B", "C", "D", "E"),
        seed=seed,
        election_timeout=(20, 40),
        heartbeat_interval=5,
    )
    leader = cluster.wait_for_leader(timeout=400)
    cluster.replicate("base", leader_id=leader, timeout=200)
    cluster.advance(10)
    cluster.isolate(leader)
    cluster.advance(2)
    cluster.propose("stale-branch", leader_id=leader)
    remaining = [node_id for node_id in cluster.node_ids if node_id != leader]
    replacement = cluster.wait_for_leader(among=remaining, timeout=500)
    cluster.replicate("kept-entry", leader_id=replacement, timeout=200)
    cluster.advance(10)
    cluster.heal()
    cluster.advance(150)
    cluster.wait_for_leader(timeout=400)
    cluster.check_invariants()
    return cluster.describe(), snapshot(cluster)


def run_fuzz_case(test: unittest.TestCase, size: int, seed: int) -> None:
    node_ids = tuple(chr(ord("A") + index) for index in range(size))
    cluster = make_cluster(
        node_ids,
        seed=seed * 37 + size,
        election_timeout=(12, 28),
        heartbeat_interval=4,
        rpc_delay=1,
    )
    schedule = random.Random(seed * 1009 + size * 17 + 5)
    previous_terms = {node_id: 0 for node_id in node_ids}
    previous_commits = {node_id: 0 for node_id in node_ids}
    previous_applied = {node_id: () for node_id in node_ids}

    try:
        for step in range(24):
            action = schedule.random()
            if action < 0.20:
                cluster.isolate(schedule.choice(node_ids))
            elif action < 0.42:
                shuffled = list(node_ids)
                schedule.shuffle(shuffled)
                cut = schedule.randint(1, size - 1)
                cluster.partition(shuffled[:cut], shuffled[cut:])
            elif action < 0.60:
                cluster.heal()

            cluster.advance(schedule.randint(1, 45))
            current_leaders = cluster.leaders()
            if current_leaders and schedule.random() < 0.70:
                target = schedule.choice(current_leaders)
                cluster.propose(
                    f"seed{seed}-size{size}-step{step}-{schedule.randrange(10000)}",
                    leader_id=target,
                )
            cluster.advance(schedule.randint(0, 3))

            cluster.check_invariants()
            assert_commit_quorum(test, cluster)
            for node_id in node_ids:
                node = cluster.nodes[node_id]
                test.assertGreaterEqual(
                    node.current_term,
                    previous_terms[node_id],
                    msg=(
                        f"term regressed on {node_id} at step {step}\n"
                        f"{cluster.describe()}"
                    ),
                )
                test.assertGreaterEqual(
                    node.commit_index,
                    previous_commits[node_id],
                    msg=(
                        f"commit regressed on {node_id} at step {step}\n"
                        f"{cluster.describe()}"
                    ),
                )
                applied = node.applied_commands
                test.assertEqual(
                    applied[: len(previous_applied[node_id])],
                    previous_applied[node_id],
                    msg=(
                        f"applied prefix changed on {node_id} at step {step}\n"
                        f"{cluster.describe()}"
                    ),
                )
                previous_terms[node_id] = node.current_term
                previous_commits[node_id] = node.commit_index
                previous_applied[node_id] = applied

        cluster.heal()
        cluster.advance(10)
        leader = cluster.wait_for_leader(timeout=600)
        final_command = f"final-seed{seed}-size{size}"
        cluster.replicate(final_command, leader_id=leader, timeout=300)

        def fully_converged() -> bool:
            logs = {cluster.nodes[node_id].log.entries for node_id in node_ids}
            commits = {cluster.nodes[node_id].commit_index for node_id in node_ids}
            applied = {
                cluster.nodes[node_id].applied_commands for node_id in node_ids
            }
            if len(logs) != 1 or len(commits) != 1 or len(applied) != 1:
                return False
            log = next(iter(logs))
            commit = next(iter(commits))
            history = next(iter(applied))
            return (
                commit == len(log)
                and history == tuple(entry.command for entry in log)
                and log[-1].command == final_command
            )

        cluster.advance_until(
            fully_converged,
            timeout=600,
            description="fuzz cluster convergence",
        )
        leader = cluster.wait_for_leader(timeout=300)
        test.assertIn(final_command, cluster.nodes[leader].applied_commands)
        cluster.check_invariants()
        assert_commit_quorum(test, cluster)
    except Exception as error:
        test.fail(
            f"fuzz case size={size} seed={seed} failed: "
            f"{type(error).__name__}: {error}\n{cluster.describe()}"
        )


class DeterminismTests(unittest.TestCase):
    def test_same_seed_and_operations_produce_identical_state(self) -> None:
        first_report, first_snapshot = run_replay_scenario(seed=19)
        second_report, second_snapshot = run_replay_scenario(seed=19)
        self.assertEqual(first_report, second_report)
        self.assertEqual(first_snapshot, second_snapshot)


class PartitionSafetyTests(unittest.TestCase):
    def test_long_stale_branch_is_removed_after_healing(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=47)
        old_leader = cluster.wait_for_leader(timeout=400)
        cluster.replicate("base", leader_id=old_leader)
        cluster.advance(10)
        ally = next(node_id for node_id in cluster.node_ids if node_id != old_leader)
        minority = {old_leader, ally}
        majority = set(cluster.node_ids) - minority
        cluster.partition(minority, majority)
        cluster.advance(2)

        for index in range(8):
            cluster.propose(f"stale-{index}", leader_id=old_leader)
        cluster.advance(10)
        for node_id in minority:
            self.assertEqual(cluster.nodes[node_id].commit_index, 1)
            self.assertEqual(cluster.nodes[node_id].log.last_index, 9)

        new_leader = cluster.wait_for_leader(among=majority, timeout=500)
        cluster.replicate("winner", leader_id=new_leader, timeout=200)
        cluster.advance(10)
        cluster.heal()

        def converged() -> bool:
            return all(
                cluster.nodes[node_id].log.commands() == ("base", "winner")
                and cluster.nodes[node_id].applied_commands == ("base", "winner")
                for node_id in cluster.node_ids
            )

        cluster.advance_until(converged, timeout=700, description="stale branch removal")
        cluster.wait_for_leader(timeout=400)
        for node_id in cluster.node_ids:
            self.assertEqual(
                cluster.nodes[node_id].log.commands(), ("base", "winner")
            )
        cluster.check_invariants()
        assert_commit_quorum(self, cluster)

    def test_isolated_minority_leader_cannot_disrupt_majority_until_heal(self) -> None:
        cluster = make_cluster(("A", "B", "C", "D", "E"), seed=59)
        old_leader = cluster.wait_for_leader(timeout=400)
        cluster.replicate("base", leader_id=old_leader)
        cluster.advance(10)
        old_term = cluster.nodes[old_leader].current_term
        remaining = [node_id for node_id in cluster.node_ids if node_id != old_leader]
        cluster.partition({old_leader}, remaining)
        replacement = cluster.wait_for_leader(among=remaining, timeout=500)
        replacement_term = cluster.nodes[replacement].current_term

        cluster.advance(200)
        self.assertEqual(cluster.nodes[old_leader].current_term, old_term)
        self.assertEqual(cluster.nodes[replacement].current_term, replacement_term)
        self.assertIs(cluster.nodes[old_leader].role, Role.LEADER)
        self.assertIs(cluster.nodes[replacement].role, Role.LEADER)
        self.assertGreater(replacement_term, old_term)
        cluster.replicate("majority-only", leader_id=replacement, timeout=200)
        self.assertEqual(
            cluster.nodes[old_leader].applied_commands, ("base",)
        )
        cluster.check_invariants()

        cluster.heal()
        cluster.advance_until(
            lambda: all(
                cluster.nodes[node_id].applied_commands == ("base", "majority-only")
                for node_id in cluster.node_ids
            ),
            timeout=700,
            description="isolated leader reconciliation",
        )
        cluster.wait_for_leader(timeout=400)
        cluster.check_invariants()

    def test_high_term_candidate_with_stale_log_never_wins(self) -> None:
        cluster = make_cluster(("A", "B", "C"), seed=61, election_timeout=(30, 50))
        leader = cluster.wait_for_leader(timeout=300)
        cluster.replicate("base", leader_id=leader)
        cluster.advance(10)
        stale = next(node_id for node_id in cluster.node_ids if node_id != leader)
        cluster.isolate(stale)
        cluster.advance(2)
        cluster.replicate("committed", leader_id=leader, timeout=200)
        cluster.advance(250)
        self.assertGreater(
            cluster.nodes[stale].current_term,
            cluster.nodes[leader].current_term,
        )
        self.assertEqual(cluster.nodes[stale].log.commands(), ("base",))

        cluster.heal()

        def converged() -> bool:
            return len(cluster.leaders()) == 1 and all(
                cluster.nodes[node_id].applied_commands == ("base", "committed")
                for node_id in cluster.node_ids
            )

        for tick in range(900):
            cluster.advance(1)
            self.assertIsNot(
                cluster.nodes[stale].role,
                Role.LEADER,
                msg=(
                    f"stale node {stale} won leadership at tick {tick}\n"
                    f"{cluster.describe()}"
                ),
            )
            if converged():
                break
        else:
            self.fail(f"cluster did not converge\n{cluster.describe()}")
        cluster.check_invariants()
        assert_commit_quorum(self, cluster)


class ReplicationStressTests(unittest.TestCase):
    def test_large_batch_is_replicated_in_one_catch_up_after_heal(self) -> None:
        cluster = make_cluster(
            ("A", "B", "C", "D", "E"),
            seed=67,
            election_timeout=(80, 120),
        )
        leader = cluster.wait_for_leader(timeout=500)
        lagging = next(node_id for node_id in cluster.node_ids if node_id != leader)
        cluster.isolate(lagging)
        cluster.advance(2)
        commands = tuple(f"batch-{index:02d}" for index in range(20))
        for command in commands:
            cluster.replicate(command, leader_id=leader, timeout=100)
        cluster.advance(10)
        self.assertEqual(cluster.nodes[lagging].log.last_index, 0)
        cluster.heal()

        def caught_up() -> bool:
            return cluster.nodes[lagging].applied_commands == commands

        cluster.advance_until(caught_up, timeout=400, description="large batch catch-up")
        cluster.advance(20)
        for node_id in cluster.node_ids:
            self.assertEqual(cluster.nodes[node_id].log.commands(), commands)
            self.assertEqual(cluster.nodes[node_id].applied_commands, commands)
        cluster.check_invariants()
        assert_commit_quorum(self, cluster)


class RandomizedSafetyTests(unittest.TestCase):
    def test_randomized_partitions_proposals_and_heals_preserve_safety(self) -> None:
        cases = ((3, 0), (3, 1), (4, 0), (4, 1), (5, 0), (5, 1), (5, 2), (6, 0))
        for size, seed in cases:
            with self.subTest(size=size, seed=seed):
                run_fuzz_case(self, size, seed)


if __name__ == "__main__":
    unittest.main()
