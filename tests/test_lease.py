import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import protocol as p
import server
from task_manager import PENDING, TaskManager
from tests.test_join_dispatch import FakeSocket, address, join


# Send one heartbeat to the Hub. task_id 0 means the worker is idle.
def beat(hub, number, now, task_id=0, attempt=0, progress=0):
    payload = p.pack_heartbeat(task_id, progress)
    message = p.Message(p.HEARTBEAT, task_id, number, attempt, payload)
    hub.handle(p.encode(message), address(number), now)


def ack(hub, number, now, task_id=1, attempt=1):
    message = p.Message(p.ACK_DISPATCH, task_id, number, attempt)
    hub.handle(p.encode(message), address(number), now)


def result(hub, number, now, status=p.STATUS_OK, task_id=1, attempt=1):
    entries = []
    if status == p.STATUS_OK:
        entries = [(100, b"x" * 32)]
    message = p.Message(p.TASK_RESULT, task_id, number, attempt, p.pack_result(status, entries))
    hub.handle(p.encode(message), address(number), now)


# Two ready workers and one task at a time, so worker 1 holds task 1 and worker 2 is spare.
def make_hub():
    sock = FakeSocket()
    hub = server.Hub(sock, TaskManager(10, 100, 50), k=1, workers=2, max_inflight=1)
    for number in range(1, 3):
        join(hub, number)
        beat(hub, number, 0.0)
    hub.assign(0.0)
    return hub, sock


def state(hub, number):
    return hub.workers[address(number)].state


class LeaseTests(unittest.TestCase):
    def test_the_lease_ends_exactly_3_seconds_after_the_ack(self):
        hub, sock = make_hub()
        ack(hub, 1, 1.0)
        beat(hub, 1, 3.0, 1, 1, 0)
        hub.check_timers(3.999)
        self.assertEqual(state(hub, 1), server.BUSY)
        hub.check_timers(4.0)
        self.assertEqual(state(hub, 1), server.QUARANTINED)
        self.assertEqual(hub.manager.tasks[1].state, PENDING)
        self.assertEqual(hub.manager.queue[0].task_id, 1)

    def test_more_progress_renews_the_lease(self):
        hub, sock = make_hub()
        ack(hub, 1, 1.0)
        beat(hub, 1, 2.0, 1, 1, 10)
        beat(hub, 1, 4.0, 1, 1, 10)
        hub.check_timers(4.999)
        self.assertEqual(state(hub, 1), server.BUSY)
        hub.check_timers(5.0)
        self.assertEqual(state(hub, 1), server.QUARANTINED)

    def test_repeated_progress_and_repeated_acks_do_not_renew(self):
        hub, sock = make_hub()
        ack(hub, 1, 1.0)
        beat(hub, 1, 2.0, 1, 1, 10)
        beat(hub, 1, 3.0, 1, 1, 10)
        ack(hub, 1, 4.0)
        hub.check_timers(5.0)
        self.assertEqual(state(hub, 1), server.QUARANTINED)

    def test_a_heartbeat_for_another_attempt_does_not_renew(self):
        hub, sock = make_hub()
        ack(hub, 1, 1.0)
        beat(hub, 1, 3.0, 1, 2, 500)
        hub.check_timers(4.0)
        self.assertEqual(state(hub, 1), server.QUARANTINED)

    def test_an_active_heartbeat_confirms_the_dispatch(self):
        hub, sock = make_hub()
        beat(hub, 1, 1.0, 1, 1, 5)
        beat(hub, 1, 3.0, 1, 1, 5)
        sock.sent.clear()
        hub.check_timers(3.999)
        self.assertEqual(sock.of_type(p.TASK_DISPATCH), [])
        hub.check_timers(4.0)
        self.assertEqual(state(hub, 1), server.QUARANTINED)

    def test_a_result_at_the_deadline_is_rejected(self):
        hub, sock = make_hub()
        ack(hub, 1, 1.0)
        beat(hub, 1, 3.0, 1, 1, 0)
        result(hub, 1, 4.0)
        self.assertEqual(sock.of_type(p.ACK_RESULT)[-1].payload[0], p.ACK_REJECTED)
        self.assertEqual(hub.manager.completed, 0)
        self.assertEqual(state(hub, 1), server.QUARANTINED)


class LivenessTests(unittest.TestCase):
    def test_a_silent_worker_is_dead_after_3_seconds(self):
        hub, sock = make_hub()
        hub.check_timers(2.999)
        self.assertEqual(state(hub, 1), server.BUSY)
        hub.check_timers(3.0)
        hub.check_timers(3.5)
        self.assertEqual(state(hub, 1), server.DEAD)
        self.assertEqual([t.task_id for t in hub.manager.queue].count(1), 1)

    def test_liveness_is_checked_before_the_lease(self):
        hub, sock = make_hub()
        ack(hub, 1, 0.0)
        hub.check_timers(10.0)
        self.assertEqual(state(hub, 1), server.DEAD)

    def test_a_dead_idle_worker_gets_no_task(self):
        sock = FakeSocket()
        hub = server.Hub(sock, TaskManager(10, 100, 50), k=1, workers=1)
        for number in range(1, 3):
            join(hub, number)
            beat(hub, number, 0.0)
        beat(hub, 2, 2.0)
        hub.check_timers(3.0)
        hub.assign(3.0)
        self.assertEqual(state(hub, 1), server.DEAD)
        self.assertIsNone(hub.workers[address(1)].task)
        self.assertEqual(hub.workers[address(2)].task.task_id, 1)


class RecoveryTests(unittest.TestCase):
    def test_only_an_idle_heartbeat_ends_quarantine(self):
        hub, sock = make_hub()
        ack(hub, 1, 0.0)
        beat(hub, 1, 2.0, 1, 1, 0)
        hub.check_timers(3.0)
        beat(hub, 1, 3.1, 1, 1, 900)
        self.assertEqual(state(hub, 1), server.QUARANTINED)
        beat(hub, 1, 3.2)
        self.assertEqual(state(hub, 1), server.AVAILABLE)

    def test_an_idle_heartbeat_revives_a_dead_worker(self):
        hub, sock = make_hub()
        hub.check_timers(3.0)
        beat(hub, 1, 3.5)
        self.assertEqual(state(hub, 1), server.AVAILABLE)

    def test_an_idle_heartbeat_does_not_end_an_assignment(self):
        hub, sock = make_hub()
        ack(hub, 1, 0.0)
        beat(hub, 1, 1.0)
        self.assertEqual(state(hub, 1), server.BUSY)

    def test_a_task_moved_to_another_worker_is_counted_once(self):
        hub, sock = make_hub()
        beat(hub, 2, 2.0)
        hub.check_timers(3.0)
        hub.assign(3.0)
        self.assertEqual(hub.workers[address(2)].task.task_id, 1)
        self.assertEqual(hub.reassigned, {1})

    def test_the_same_worker_is_not_counted(self):
        hub, sock = make_hub()
        hub.check_timers(3.0)
        beat(hub, 1, 3.5)
        hub.assign(3.5)
        self.assertEqual(hub.workers[address(1)].task.task_id, 1)
        self.assertEqual(hub.reassigned, set())

    def test_an_error_result_quarantines_without_counting(self):
        hub, sock = make_hub()
        beat(hub, 2, 0.5)
        result(hub, 1, 1.0, status=p.STATUS_ERROR)
        self.assertEqual(state(hub, 1), server.QUARANTINED)
        hub.assign(1.0)
        self.assertEqual(hub.workers[address(2)].task.task_id, 1)
        self.assertEqual(hub.reassigned, set())


if __name__ == "__main__":
    unittest.main()
