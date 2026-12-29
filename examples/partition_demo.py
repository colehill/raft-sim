"""Demonstrate leader failover and log reconciliation across a partition.

Run from the repository root with::

    python3 -m examples.partition_demo
"""

from __future__ import annotations

from raft_sim import Cluster, Role


def print_cluster(cluster: Cluster, title: str) -> None:
    print(f"\n=== {title} (time={cluster.now}) ===")
    topology = cluster.network.topology or "fully connected"
    print(f"topology: {topology}")
    for node_id in cluster.node_ids:
        node = cluster.nodes[node_id]
        print(
            f"  {node_id}: {node.role.value:9s} term={node.current_term} "
            f"commit={node.commit_index} applied={node.applied_commands} "
            f"log={node.log.commands()}"
        )


def main() -> None:
    cluster = Cluster(
        ["A", "B", "C", "D", "E"],
        seed=5,
        election_timeout_range=(20, 40),
        heartbeat_interval=5,
    )

    leader = cluster.wait_for_leader(timeout=300)
    cluster.replicate("set x=1", leader_id=leader)
    cluster.advance(10)
    print_cluster(cluster, f"healthy cluster elected {leader}")

    old_term = cluster.nodes[leader].current_term
    cluster.isolate(leader)
    cluster.advance(2)
    cluster.propose("stale-write-from-isolated-leader", leader_id=leader)
    remaining = [node_id for node_id in cluster.node_ids if node_id != leader]
    new_leader = cluster.wait_for_leader(among=remaining, timeout=400)
    cluster.replicate("set y=2", leader_id=new_leader)
    cluster.advance(20)
    print_cluster(
        cluster,
        f"partitioned: old leader {leader} (term {old_term}) vs "
        f"majority leader {new_leader}",
    )
    cluster.check_invariants()

    cluster.heal()

    def converged() -> bool:
        return len(cluster.leaders()) == 1 and all(
            cluster.nodes[node_id].applied_commands == ("set x=1", "set y=2")
            for node_id in cluster.node_ids
        )

    cluster.advance_until(converged, timeout=700, description="cluster reconciliation")
    print_cluster(cluster, "healed cluster converged")
    final_leader = cluster.wait_for_leader(timeout=300)
    assert cluster.nodes[final_leader].role is Role.LEADER
    cluster.check_invariants()
    print("\nAll nodes agree; the isolated stale write was never applied.")


if __name__ == "__main__":
    main()
