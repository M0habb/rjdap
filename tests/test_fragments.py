import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import protocol as p
import server
from task_manager import TaskManager
from tests.test_join_dispatch import HUB, FakeSocket, address, compute_all, dispatch, idle, join, make_worker


# A worker that has just sent its first K=32 result for task 1.
def computed_worker(k=32):
    node, sock = make_worker(k=k)
    node.handle(dispatch(1, 1, 1), HUB, 0.0)
    compute_all(node)
    fragments = [p.encode(m) for m in sock.of_type(p.TASK_RESULT)]
    sock.sent.clear()
    sock.raw.clear()
    return node, sock, fragments


# A Hub whose worker 1 holds task 1.
def make_hub(k=32):
    sock = FakeSocket()
    hub = server.Hub(sock, TaskManager(10, 100, 50), k=k, workers=1, max_inflight=1)
    join(hub, 1)
    idle(hub, 1)
    hub.assign(0.0)
    sock.sent.clear()
    return hub, sock


def nack(indexes, fragment_id=1, attempt=1):
    message = p.Message(p.FRAGMENT_NACK, 1, 1, attempt, p.pack_nack(indexes), fragment_id=fragment_id)
    return p.encode(message)


def fragment(index, payload, task_id=1, fragment_id=1, number=1, count=3):
    message = p.Message(p.TASK_RESULT, task_id, number, 1, payload, fragment_id, index, count)
    return p.encode(message)


def codes(sock):
    return [m.payload[0] for m in sock.of_type(p.ACK_RESULT)]


class WorkerFragmentTests(unittest.TestCase):
    def test_k32_is_split_into_three_packets(self):
        node, sock, fragments = computed_worker()
        messages = [p.decode(raw) for raw in fragments]
        self.assertEqual([len(raw) for raw in fragments], [512, 512, 324])
        self.assertEqual([m.fragment_index for m in messages], [0, 1, 2])
        self.assertEqual({(m.fragment_id, m.fragment_count) for m in messages}, {(1, 3)})

    def test_a_small_result_is_not_fragmented(self):
        node, sock, fragments = computed_worker(k=12)
        message = p.decode(fragments[0])
        self.assertEqual(len(fragments), 1)
        self.assertEqual((message.fragment_id, message.fragment_index, message.fragment_count), (0, 0, 1))

    def test_each_new_result_gets_a_new_fragment_id(self):
        node, sock, fragments = computed_worker()
        node.handle(dispatch(2, 1, 2), HUB, 0.0)
        compute_all(node)
        self.assertEqual(sock.of_type(p.TASK_RESULT)[0].fragment_id, 2)

    def test_a_full_retry_resends_the_same_three_packets(self):
        node, sock, fragments = computed_worker()
        node.resend_result(node.result_deadline)
        self.assertEqual(sock.raw, fragments)

    def test_a_nack_resends_only_the_missing_packets_and_keeps_the_timer(self):
        node, sock, fragments = computed_worker()
        deadline = node.result_deadline
        node.handle(nack([1]), HUB, 0.01)
        self.assertEqual(sock.raw, [fragments[1]])
        self.assertEqual((node.result_deadline, node.result_sends), (deadline, 1))

    def test_at_most_three_nack_bursts_are_answered(self):
        node, sock, fragments = computed_worker()
        for number in range(5):
            node.handle(nack([0]), HUB, 0.01)
        self.assertEqual(len(sock.raw), 3)

    def test_a_nack_that_does_not_match_is_ignored(self):
        node, sock, fragments = computed_worker()
        node.handle(nack([1], fragment_id=2), HUB, 0.01)
        node.handle(nack([1], attempt=2), HUB, 0.01)
        node.handle(nack([1, 3]), HUB, 0.01)
        self.assertEqual(sock.raw, [])


class HubReassemblyTests(unittest.TestCase):
    def test_fragments_in_any_order_are_registered_once(self):
        node, node_sock, fragments = computed_worker()
        hub, sock = make_hub()
        for index in (2, 0, 1):
            hub.handle(fragments[index], address(1), 0.0)
        self.assertEqual(codes(sock), [p.ACK_ACCEPTED])
        self.assertEqual(hub.records, {})
        for raw in fragments:
            hub.handle(raw, address(1), 0.1)
        self.assertEqual(codes(sock), [p.ACK_ACCEPTED, p.ACK_DUPLICATE])
        self.assertEqual(hub.manager.completed, 1)

    def test_a_nack_is_sent_after_50_ms_of_silence(self):
        node, node_sock, fragments = computed_worker()
        hub, sock = make_hub()
        hub.handle(fragments[0], address(1), 0.0)
        hub.check_timers(0.049)
        self.assertEqual(sock.of_type(p.FRAGMENT_NACK), [])
        hub.check_timers(0.05)
        message = sock.of_type(p.FRAGMENT_NACK)[0]
        self.assertEqual(p.unpack_nack(message.payload), [1, 2])
        self.assertEqual((message.fragment_id, message.fragment_index, message.fragment_count), (1, 0, 1))

    def test_a_duplicate_fragment_does_not_delay_the_nack(self):
        node, node_sock, fragments = computed_worker()
        hub, sock = make_hub()
        hub.handle(fragments[0], address(1), 0.0)
        hub.handle(fragments[0], address(1), 0.04)
        hub.check_timers(0.05)
        self.assertEqual(len(sock.of_type(p.FRAGMENT_NACK)), 1)

    def test_three_nack_rounds_then_the_record_is_discarded(self):
        hub, sock = make_hub()
        hub.handle(fragment(0, b"a" * 490), address(1), 0.0)
        for step in range(1, 7):
            hub.check_timers(step * 0.06)
        self.assertEqual(len(sock.of_type(p.FRAGMENT_NACK)), 3)
        self.assertEqual(hub.records, {})

    def test_a_record_lives_at_most_one_second(self):
        hub, sock = make_hub()
        hub.handle(fragment(0, b"a" * 490), address(1), 0.0)
        hub.check_timers(1.0)
        self.assertEqual(hub.records, {})
        self.assertEqual(sock.of_type(p.FRAGMENT_NACK), [])

    def test_a_full_retry_reopens_a_discarded_record(self):
        node, node_sock, fragments = computed_worker()
        hub, sock = make_hub()
        hub.handle(fragments[0], address(1), 0.0)
        hub.check_timers(1.0)
        for raw in fragments:
            hub.handle(raw, address(1), 1.1)
        self.assertEqual(codes(sock), [p.ACK_ACCEPTED])

    def test_conflicting_bytes_discard_the_record(self):
        hub, sock = make_hub()
        hub.handle(fragment(0, b"a" * 490), address(1), 0.0)
        hub.handle(fragment(0, b"b" * 490), address(1), 0.0)
        self.assertEqual(hub.records, {})
        self.assertEqual(hub.manager.completed, 0)

    def test_a_fragment_count_that_does_not_fit_k_is_dropped(self):
        hub, sock = make_hub()
        hub.handle(fragment(0, b"a" * 490, count=4), address(1), 0.0)
        self.assertEqual(hub.records, {})

    def test_the_fifth_record_of_a_worker_evicts_the_oldest(self):
        hub, sock = make_hub()
        for fragment_id in range(1, 6):
            hub.handle(fragment(0, b"a" * 490, fragment_id=fragment_id), address(1), fragment_id * 0.01)
        self.assertEqual(sorted(key[3] for key in hub.records), [2, 3, 4, 5])

    def test_no_more_than_64_records_in_total(self):
        hub, sock = make_hub()
        for number in range(2, 18):
            join(hub, number)
        for number in range(1, 18):
            for fragment_id in range(1, 5):
                raw = fragment(0, b"a" * 490, fragment_id=fragment_id, number=number)
                hub.handle(raw, address(number), 0.0)
        self.assertEqual(len(hub.records), 64)


class RepairTests(unittest.TestCase):
    def test_a_lost_fragment_is_repaired_by_a_nack(self):
        node, node_sock, fragments = computed_worker()
        hub, sock = make_hub()
        hub.handle(fragments[0], address(1), 0.0)
        hub.handle(fragments[2], address(1), 0.0)
        hub.check_timers(0.05)
        node.handle(sock.raw[-1], HUB, 0.06)
        for raw in node_sock.raw:
            hub.handle(raw, address(1), 0.07)
        self.assertEqual(codes(sock), [p.ACK_ACCEPTED])


if __name__ == "__main__":
    unittest.main()
