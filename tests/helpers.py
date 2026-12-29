"""Shared constructors used by the test modules."""

from __future__ import annotations

import random
from typing import Iterable

from raft_sim import Cluster, RaftNode


def make_node(
    node_id: str = "A",
    peers: Iterable[str] = ("B", "C"),
    *,
    rng_seed: int = 1,
    election_timeout: tuple[int, int] = (10, 10),
    heartbeat_interval: int = 3,
    initial_time: int = 0,
) -> RaftNode:
    """Build an isolated node with deterministic timers for focused tests."""

    return RaftNode(
        node_id,
        peers,
        election_timeout_range=election_timeout,
        heartbeat_interval=heartbeat_interval,
        rng=random.Random(rng_seed),
        initial_time=initial_time,
    )


def make_cluster(
    node_ids: Iterable[str] = ("A", "B", "C"),
    *,
    seed: int = 11,
    election_timeout: tuple[int, int] = (20, 40),
    heartbeat_interval: int = 5,
    rpc_delay: int = 1,
) -> Cluster:
    """Build a cluster with timeouts comfortably above the heartbeat interval."""

    return Cluster(
        node_ids,
        seed=seed,
        election_timeout_range=election_timeout,
        heartbeat_interval=heartbeat_interval,
        rpc_delay=rpc_delay,
    )
