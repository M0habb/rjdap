import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import protocol as p
from task_manager import COMPLETED, PENDING, TaskManager


def good(number, digest_byte=1):
    return p.pack_result(p.STATUS_OK, [(number, bytes(31) + bytes([digest_byte]))])


class ClassifierTests(unittest.TestCase):
    def setUp(self):
        self.manager = TaskManager(3, 100, 50)
        self.task = self.manager.next_task(1)

    def classify(self, payload, worker_id=1, attempt=1, task_id=1):
        return self.manager.classify(task_id, worker_id, attempt, payload, 1)

    def test_tasks_cover_consecutive_ranges(self):
        ranges = [(task.start, task.end) for task in self.manager.tasks.values()]
        self.assertEqual(ranges, [(100, 149), (150, 199), (200, 249)])

    def test_valid_result_completes_the_task(self):
        self.assertEqual(self.classify(good(120)), p.ACK_ACCEPTED)
        self.assertEqual(self.task.state, COMPLETED)

    def test_completed_task_never_changes(self):
        self.classify(good(120))
        self.assertEqual(self.classify(good(120)), p.ACK_DUPLICATE)
        self.assertEqual(self.classify(good(121)), p.ACK_REJECTED)
        self.assertEqual(self.classify(good(120), attempt=2), p.ACK_REJECTED)
        self.assertEqual(self.classify(good(120), worker_id=2), p.ACK_REJECTED)
        self.assertEqual(self.task.result, good(120))
        self.assertEqual(self.manager.completed, 1)

    def test_wrong_results_leave_the_task_assigned(self):
        cases = {
            "unknown task": {"payload": good(120), "task_id": 9},
            "malformed": {"payload": b"garbage"},
            "number outside the range": {"payload": good(999)},
            "wrong worker": {"payload": good(120), "worker_id": 2},
            "wrong attempt": {"payload": good(120), "attempt": 2},
        }
        for name, case in cases.items():
            with self.subTest(name):
                self.assertEqual(self.classify(**case), p.ACK_REJECTED)
        self.assertEqual(self.manager.completed, 0)

    def test_a_worker_error_puts_the_task_back_in_front(self):
        error = p.pack_result(p.STATUS_ERROR, [])
        self.assertEqual(self.classify(error), p.ACK_REJECTED)
        self.assertEqual(self.task.state, PENDING)
        again = self.manager.next_task(2)
        self.assertEqual((again.task_id, again.attempt), (1, 2))

    def test_a_result_for_a_requeued_task_is_rejected(self):
        self.manager.requeue(self.task)
        self.assertEqual(self.classify(good(120)), p.ACK_REJECTED)


if __name__ == "__main__":
    unittest.main()
