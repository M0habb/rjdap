import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

import analyze
import run_crash
from tests.test_analyze import A, B, write_log


class RunCrashTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)

    def hub(self, rows):
        write_log(self.folder, "hub.csv", "hub", rows)
        return self.folder / "hub.csv"

    def worker(self, rows):
        write_log(self.folder, "worker1.csv", "worker", rows)
        return self.folder / "worker1.csv"

    def test_accepted_count_counts_only_accepted_results(self):
        path = self.hub([(0, "result", A, 1, "code=0"),
                         (1, "result", A, 2, "code=0"),
                         (2, "result", A, 2, "code=1"),
                         (3, "result", B, 3, "code=2"),
                         (4, "dispatch", B, 4, "attempt=1")])
        self.assertEqual(run_crash.accepted_count(path), 2)

    def test_accepted_count_is_zero_before_the_log_exists(self):
        self.assertEqual(run_crash.accepted_count(self.folder / "hub.csv"), 0)

    def test_open_task_is_the_task_started_but_not_ended(self):
        path = self.worker([(0, "compute_start", "hub", 1, ""),
                            (1, "compute_end", "hub", 1, ""),
                            (2, "compute_start", "hub", 2, "")])
        self.assertEqual(run_crash.open_task(path), "2")

    def test_open_task_is_none_when_every_task_has_ended(self):
        path = self.worker([(0, "compute_start", "hub", 1, ""),
                            (1, "compute_end", "hub", 1, "")])
        self.assertIsNone(run_crash.open_task(path))

    def test_open_task_follows_a_cancelled_task_to_the_new_one(self):
        path = self.worker([(0, "compute_start", "hub", 5, ""),
                            (1, "compute_start", "hub", 6, "")])
        self.assertEqual(run_crash.open_task(path), "6")

    def test_open_task_is_none_before_the_log_exists(self):
        self.assertIsNone(run_crash.open_task(self.folder / "worker1.csv"))

    def test_open_task_ignores_a_half_written_last_line(self):
        path = self.worker([(0, "compute_start", "hub", 1, ""),
                            (1, "compute_end", "hub", 1, "")])
        with path.open("a", encoding="utf-8") as file:
            file.write("2026-12-15T10:00:00.5+00:00,worker,compute_st")
        self.assertIsNone(run_crash.open_task(path))

    def test_threshold_is_repeatable_and_between_20_and_60_percent(self):
        self.assertEqual(run_crash.pick_threshold(7, 1000), run_crash.pick_threshold(7, 1000))
        seen = set()
        for seed in range(1, 40):
            threshold = run_crash.pick_threshold(seed, 1000)
            seen.add(threshold)
            self.assertGreaterEqual(threshold, 200)
            self.assertLessEqual(threshold, 600)
        self.assertGreater(len(seen), 10)

    def test_exit_file_is_read_back_by_the_analyzer(self):
        moment = datetime(2026, 12, 15, 10, 0, 5, tzinfo=timezone.utc)
        run_crash.write_exit(self.folder, "worker1", moment)
        self.assertEqual(analyze.read_exits(self.folder), {"worker1": moment})

    def test_dispatches_to_the_dead_worker_after_its_expiry_are_counted(self):
        path = self.hub([(0, "join", A, 0, "worker_id=1"),
                         (1, "join", B, 0, "worker_id=2"),
                         (2, "dispatch", A, 1, "attempt=1"),
                         (3, "worker_dead", A, 1, "attempt=1"),
                         (4, "dispatch", B, 1, "attempt=2"),
                         (5, "dispatch", A, 9, "attempt=1")])
        self.assertEqual(run_crash.dispatches_after_expiry(path, 1), 1)

    def test_no_dispatch_to_the_dead_worker_gives_zero(self):
        path = self.hub([(0, "join", A, 0, "worker_id=1"),
                         (1, "dispatch", A, 1, "attempt=1"),
                         (2, "lease_expired", A, 1, "attempt=1"),
                         (3, "dispatch", B, 1, "attempt=2")])
        self.assertEqual(run_crash.dispatches_after_expiry(path, 1), 0)


if __name__ == "__main__":
    unittest.main()
