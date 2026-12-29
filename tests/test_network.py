"""Tests for deterministic transport, partitions, isolation, and healing."""

from __future__ import annotations

import unittest

from raft_sim import (
    Network,
    NetworkTopologyError,
    RequestVoteRequest,
    RequestVoteResponse,
)


def heartbeat(sender: str, term: int = 1) -> RequestVoteRequest:
    return RequestVoteRequest(sender, term, 0, 0)


class NetworkConstructionTests(unittest.TestCase):
    def test_initial_network_is_fully_connected_and_idle(self) -> None:
        network = Network(["A", "B", "C"], rpc_delay=2)
        self.assertEqual(network.node_ids, ("A", "B", "C"))
        self.assertEqual(network.now, 0)
        self.assertEqual(network.pending, 0)
        self.assertIsNone(network.partitions)
        self.assertIsNone(network.topology)
        self.assertEqual(network.stats.attempted, 0)
        for first in network.node_ids:
            for second in network.node_ids:
                self.assertTrue(network.is_connected(first, second))

    def test_constructor_rejects_invalid_nodes_and_delay(self) -> None:
        with self.assertRaises(ValueError):
            Network([])
        with self.assertRaises(ValueError):
            Network(["A", "A"])
        with self.assertRaises(ValueError):
            Network(["A", ""])
        with self.assertRaises(ValueError):
            Network(["A", 1])  # type: ignore[list-item]
        for delay in (0, -1, True):
            with self.subTest(delay=delay), self.assertRaises(ValueError):
                Network(["A"], rpc_delay=delay)


class PartitionTopologyTests(unittest.TestCase):
    def test_partition_groups_connect_only_within_a_group(self) -> None:
        network = Network(["A", "B", "C", "D"])
        network.set_partition({"A", "B"}, {"C", "D"})
        self.assertEqual(network.topology, (("A", "B"), ("C", "D")))
        self.assertTrue(network.is_connected("A", "B"))
        self.assertTrue(network.is_connected("C", "D"))
        self.assertFalse(network.is_connected("A", "C"))
        self.assertFalse(network.is_connected("B", "D"))
        self.assertTrue(network.is_connected("A", "A"))

    def test_unlisted_nodes_are_isolated_from_each_other(self) -> None:
        network = Network(["A", "B", "C", "D"])
        network.set_partition({"A", "B"})
        self.assertTrue(network.is_connected("A", "B"))
        self.assertFalse(network.is_connected("A", "C"))
        self.assertFalse(network.is_connected("C", "D"))

    def test_new_partition_replaces_previous_topology(self) -> None:
        network = Network(["A", "B", "C"])
        network.set_partition({"A", "B"}, {"C"})
        self.assertTrue(network.is_connected("A", "B"))
        self.assertFalse(network.is_connected("B", "C"))
        network.set_partition({"A"}, {"B", "C"})
        self.assertFalse(network.is_connected("A", "B"))
        self.assertTrue(network.is_connected("B", "C"))
        self.assertEqual(network.topology, (("A",), ("B", "C")))

    def test_partition_validation_rejects_malformed_groups(self) -> None:
        network = Network(["A", "B", "C"])
        bad_calls = (
            lambda: network.set_partition(),
            lambda: network.set_partition(set()),
            lambda: network.set_partition("AB"),
            lambda: network.set_partition({"A", "Z"}),
            lambda: network.set_partition({"A", "B"}, {"B", "C"}),
        )
        for call in bad_calls:
            with self.subTest(call=call), self.assertRaises(NetworkTopologyError):
                call()
        self.assertIsNone(network.partitions)

    def test_isolate_and_heal_restore_connectivity(self) -> None:
        network = Network(["A", "B", "C"])
        network.isolate("B")
        self.assertEqual(network.topology, (("A", "C"), ("B",)))
        self.assertTrue(network.is_connected("A", "C"))
        self.assertFalse(network.is_connected("A", "B"))
        self.assertFalse(network.is_connected("B", "C"))
        network.heal()
        self.assertIsNone(network.partitions)
        self.assertTrue(network.is_connected("A", "B"))
        self.assertTrue(network.is_connected("B", "C"))

    def test_isolating_the_only_node_is_valid(self) -> None:
        network = Network(["A"])
        network.isolate("A")
        self.assertEqual(network.topology, (("A",),))
        self.assertTrue(network.is_connected("A", "A"))
        network.heal()
        self.assertIsNone(network.topology)

    def test_unknown_endpoints_raise_topology_error(self) -> None:
        network = Network(["A", "B"])
        with self.assertRaises(NetworkTopologyError):
            network.isolate("Z")
        with self.assertRaises(NetworkTopologyError):
            network.is_connected("A", "Z")
        with self.assertRaises(NetworkTopologyError):
            network.send("Z", "A", heartbeat("Z"))
        with self.assertRaises(NetworkTopologyError):
            network.send("A", "Z", heartbeat("A"))
        with self.assertRaises(NetworkTopologyError):
            network.send("A", "A", heartbeat("A"))


class DeliveryTests(unittest.TestCase):
    def test_messages_deliver_after_delay_in_fifo_order(self) -> None:
        network = Network(["A", "B"], rpc_delay=2)
        first = heartbeat("A", 1)
        second = RequestVoteResponse("B", 1, True)
        self.assertTrue(network.send("A", "B", first))
        self.assertTrue(network.send("B", "A", second))
        self.assertEqual(network.advance_to(1), ())
        self.assertEqual(network.pending, 2)
        due = network.advance_to(2)
        self.assertEqual(len(due), 2)
        self.assertEqual([delivery.message for delivery in due], [first, second])
        self.assertEqual([delivery.sequence for delivery in due], [1, 2])
        self.assertEqual([delivery.deliver_at for delivery in due], [2, 2])
        self.assertEqual(network.pending, 0)

    def test_send_across_active_partition_is_dropped_immediately(self) -> None:
        network = Network(["A", "B"], rpc_delay=1)
        network.set_partition({"A"}, {"B"})
        accepted = network.send("A", "B", heartbeat("A"))
        self.assertFalse(accepted)
        self.assertEqual(network.pending, 0)
        self.assertEqual(network.stats.attempted, 1)
        self.assertEqual(network.stats.accepted, 0)
        self.assertEqual(network.stats.dropped_by_partition, 1)
        self.assertEqual(network.stats.rejected_on_send, 1)
        self.assertEqual(network.stats.dropped_in_flight, 0)
        self.assertEqual(network.advance_to(5), ())

    def test_in_flight_message_is_dropped_if_partition_forms_before_delivery(self) -> None:
        network = Network(["A", "B"], rpc_delay=3)
        self.assertTrue(network.send("A", "B", heartbeat("A")))
        network.set_partition({"A"}, {"B"})
        self.assertEqual(network.advance_to(3), ())
        self.assertEqual(network.stats.accepted, 1)
        self.assertEqual(network.stats.delivered, 0)
        self.assertEqual(network.stats.dropped_by_partition, 1)
        self.assertEqual(network.stats.rejected_on_send, 0)
        self.assertEqual(network.stats.dropped_in_flight, 1)
        self.assertEqual(network.pending, 0)
        stats = network.stats
        self.assertEqual(
            stats.accepted,
            stats.delivered + stats.dropped_in_flight + stats.in_flight,
        )

    def test_in_flight_message_delivers_if_healed_before_due_time(self) -> None:
        network = Network(["A", "B"], rpc_delay=3)
        self.assertTrue(network.send("A", "B", heartbeat("A")))
        network.set_partition({"A"}, {"B"})
        network.heal()
        due = network.advance_to(3)
        self.assertEqual(len(due), 1)
        self.assertEqual(network.stats.delivered, 1)
        self.assertEqual(network.stats.dropped_by_partition, 0)
        self.assertEqual(network.stats.rejected_on_send, 0)
        self.assertEqual(network.stats.dropped_in_flight, 0)

    def test_statistics_track_accepted_delivered_dropped_and_in_flight(self) -> None:
        network = Network(["A", "B", "C"], rpc_delay=2)
        for index in range(3):
            self.assertTrue(network.send("A", "B", heartbeat("A")))
        self.assertEqual(network.stats.attempted, 3)
        self.assertEqual(network.stats.accepted, 3)
        self.assertEqual(network.stats.delivered, 0)
        self.assertEqual(network.stats.in_flight, 3)
        self.assertEqual(len(network.advance_to(2)), 3)
        network.set_partition({"A", "B"}, {"C"})
        self.assertFalse(network.send("A", "C", heartbeat("A")))
        stats = network.stats
        self.assertEqual(stats.attempted, 4)
        self.assertEqual(stats.accepted, 3)
        self.assertEqual(stats.delivered, 3)
        self.assertEqual(stats.dropped_by_partition, 1)
        self.assertEqual(stats.rejected_on_send, 1)
        self.assertEqual(stats.dropped_in_flight, 0)
        self.assertEqual(stats.in_flight, 0)
        self.assertEqual(stats.attempted, stats.accepted + stats.rejected_on_send)
        self.assertEqual(
            stats.accepted,
            stats.delivered + stats.dropped_in_flight + stats.in_flight,
        )

    def test_time_cannot_move_backwards_or_non_integer(self) -> None:
        network = Network(["A", "B"])
        network.advance_to(4)
        with self.assertRaises(ValueError):
            network.advance_to(3)
        with self.assertRaises(ValueError):
            network.advance_to(True)


if __name__ == "__main__":
    unittest.main()
