import hashlib
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import protocol as p
import server
import worker
from task_manager import TaskManager

HUB = ("127.0.0.1", 9000)


class FakeSocket:
    def __init__(self):
        self.sent = []
        self.raw = []

    def sendto(self, packet, address):
        self.raw.append(packet)
        self.sent.append(p.decode(packet))

    def of_type(self, message_type):
        return [message for message in self.sent if message.message_type == message_type]


def address(number):
    return ("127.0.0.1", 50000 + number)


def make_hub(tasks=10, k=1):
    sock = FakeSocket()
    return server.Hub(sock, TaskManager(tasks, 100, 50), k=k), sock


def join(hub, number):
    hub.handle(p.encode(p.Message(p.WORKER_JOIN)), address(number), 0.0)


def idle(hub, number):
    beat = p.Message(p.HEARTBEAT, 0, number, 0, p.pack_heartbeat(0, 0))
    hub.handle(p.encode(beat), address(number), 0.0)


def four_ready(hub):
    for number in range(1, 5):
        join(hub, number)
        idle(hub, number)
    hub.assign(0.0)


def make_worker(k=1, joined=True):
    sock = FakeSocket()
    node = worker.Worker(sock, HUB, k=k)
    if joined:
        node.handle(p.encode(p.Message(p.JOIN_ACK, worker_id=1)), HUB, 0.0)
        sock.sent.clear()
        sock.raw.clear()
    return node, sock


def dispatch(task_id, attempt, seq, start=100, end=149):
    payload = p.pack_dispatch(start, end, seq)
    return p.encode(p.Message(p.TASK_DISPATCH, task_id, 1, attempt, payload))


def compute_all(node):
    while node.computing:
        node.compute_slice()


class JoinTests(unittest.TestCase):
    def test_one_id_per_address(self):
        hub, sock = make_hub()
        join(hub, 1)
        join(hub, 1)
        join(hub, 2)
        self.assertEqual([m.worker_id for m in sock.of_type(p.JOIN_ACK)], [1, 1, 2])

    def test_no_dispatch_until_four_workers_are_ready(self):
        hub, sock = make_hub()
        for number in range(1, 5):
            join(hub, number)
        for number in range(1, 4):
            idle(hub, number)
        hub.assign(0.0)
        self.assertEqual(sock.of_type(p.TASK_DISPATCH), [])
        idle(hub, 4)
        hub.assign(0.0)
        self.assertEqual([m.task_id for m in sock.of_type(p.TASK_DISPATCH)], [1, 2, 3, 4])

    def test_setup_deadline(self):
        hub, sock = make_hub()
        self.assertFalse(hub.setup_expired(hub.start_time + 14.9))
        self.assertTrue(hub.setup_expired(hub.start_time + 15.0))

    def test_worker_ignores_a_dispatch_before_join_ack(self):
        node, sock = make_worker(joined=False)
        node.handle(dispatch(1, 1, 1), HUB, 0.0)
        self.assertFalse(node.computing)
        self.assertEqual(sock.sent, [])

    def test_join_is_repeated_then_gives_up(self):
        node, sock = make_worker(joined=False)
        for second in range(10):
            node.tick(float(second))
        self.assertEqual(len(sock.of_type(p.WORKER_JOIN)), 6)
        self.assertTrue(node.failed)

    def test_worker_sends_an_idle_heartbeat_after_join_ack(self):
        node, sock = make_worker(joined=False)
        node.handle(p.encode(p.Message(p.JOIN_ACK, worker_id=3)), HUB, 0.0)
        beat = sock.of_type(p.HEARTBEAT)[0]
        self.assertEqual((beat.worker_id, beat.task_id), (3, 0))


class HubDispatchTests(unittest.TestCase):
    def test_an_unconfirmed_dispatch_is_sent_four_times_then_requeued(self):
        hub, sock = make_hub(tasks=4)
        four_ready(hub)
        for tenth in range(1, 30):
            hub.check_timers(tenth / 10)
        copies = [raw for raw, m in zip(sock.raw, sock.sent) if m.message_type == p.TASK_DISPATCH and m.task_id == 1]
        self.assertEqual(len(copies), 4)
        self.assertEqual(len(set(copies)), 1)
        self.assertEqual(sorted(task.task_id for task in hub.manager.queue), [1, 2, 3, 4])

    def test_ack_dispatch_stops_the_retransmission(self):
        hub, sock = make_hub()
        four_ready(hub)
        hub.handle(p.encode(p.Message(p.ACK_DISPATCH, 1, 1, 1)), address(1), 0.0)
        sock.sent.clear()
        hub.check_timers(2.0)
        self.assertNotIn(1, [m.task_id for m in sock.of_type(p.TASK_DISPATCH)])

    def test_a_repeated_result_is_registered_once(self):
        hub, sock = make_hub()
        four_ready(hub)
        node, node_sock = make_worker()
        node.handle(dispatch(1, 1, 1), HUB, 0.0)
        compute_all(node)
        result = node_sock.raw[-1]
        hub.handle(result, address(1), 0.0)
        hub.handle(result, address(1), 0.0)
        self.assertEqual([m.payload[0] for m in sock.of_type(p.ACK_RESULT)], [p.ACK_ACCEPTED, p.ACK_DUPLICATE])
        self.assertEqual((hub.manager.completed, hub.duplicates), (1, 1))

    def test_a_result_from_an_unknown_address_is_dropped(self):
        hub, sock = make_hub()
        four_ready(hub)
        hub.handle(p.encode(p.Message(p.ACK_DISPATCH, 1, 1, 1)), address(9), 0.0)
        self.assertEqual(sock.of_type(p.ACK_RESULT), [])


class WorkerDispatchTests(unittest.TestCase):
    def test_the_same_dispatch_is_only_acknowledged_again(self):
        node, sock = make_worker()
        node.handle(dispatch(1, 1, 1), HUB, 0.0)
        compute_all(node)
        node.handle(dispatch(1, 1, 1), HUB, 0.0)
        self.assertFalse(node.computing)
        self.assertEqual(len(sock.of_type(p.ACK_DISPATCH)), 2)
        self.assertEqual(len(sock.of_type(p.TASK_RESULT)), 1)

    def test_old_and_conflicting_dispatches_are_ignored(self):
        node, sock = make_worker()
        node.handle(dispatch(5, 1, 3), HUB, 0.0)
        node.handle(dispatch(2, 1, 2), HUB, 0.0)
        node.handle(dispatch(7, 1, 3), HUB, 0.0)
        self.assertEqual(node.assignment[0], 5)
        self.assertEqual(len(sock.of_type(p.ACK_DISPATCH)), 1)

    def test_a_newer_dispatch_replaces_the_old_one(self):
        node, sock = make_worker()
        node.handle(dispatch(1, 1, 1), HUB, 0.0)
        compute_all(node)
        node.handle(dispatch(2, 1, 2), HUB, 0.0)
        self.assertTrue(node.computing)
        self.assertEqual(node.result_packets, [])

    def test_result_is_resent_until_acknowledged(self):
        node, sock = make_worker()
        node.handle(dispatch(1, 1, 1), HUB, 0.0)
        compute_all(node)
        node.tick(node.result_deadline)
        self.assertEqual(len(sock.of_type(p.TASK_RESULT)), 2)
        ack = p.Message(p.ACK_RESULT, 1, 1, 1, p.pack_ack_result(p.ACK_ACCEPTED))
        node.handle(p.encode(ack), HUB, 0.0)
        self.assertEqual(node.result_packets, [])
        self.assertEqual(sock.sent[-1].message_type, p.HEARTBEAT)
        self.assertEqual(sock.sent[-1].task_id, 0)

    def test_result_is_sent_six_times_at_most(self):
        node, sock = make_worker()
        node.handle(dispatch(1, 1, 1), HUB, 0.0)
        compute_all(node)
        for number in range(10):
            node.tick(node.result_deadline + 0.01)
        self.assertEqual(len(sock.of_type(p.TASK_RESULT)), 6)
        self.assertEqual(node.result_packets, [])


class ComputeTests(unittest.TestCase):
    def test_top_k_matches_a_full_sort(self):
        node, sock = make_worker(k=3)
        node.handle(dispatch(1, 1, 1, 100, 1100), HUB, 0.0)
        compute_all(node)
        pairs = sorted((hashlib.sha256(str(x).encode("ascii")).digest(), x) for x in range(100, 1101))
        expected = [(number, digest) for digest, number in pairs[:3]]
        result = sock.of_type(p.TASK_RESULT)[0]
        self.assertEqual(p.unpack_result(result.payload, 3), (p.STATUS_OK, expected))

    def test_heartbeat_while_computing_names_the_task(self):
        node, sock = make_worker()
        node.handle(dispatch(4, 2, 1, 1, 10000000), HUB, 0.0)
        node.compute_slice()
        node.tick(1.0)
        beat = sock.of_type(p.HEARTBEAT)[-1]
        self.assertEqual((beat.task_id, beat.attempt), (4, 2))
        self.assertGreater(p.unpack_heartbeat(beat.payload)[1], 0)


if __name__ == "__main__":
    unittest.main()
