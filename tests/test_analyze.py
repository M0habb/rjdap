import csv
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import analyze

START = datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)
HEADER = ["timestamp", "role", "event", "peer", "task_id", "detail"]
A = "127.0.0.1:50001"
B = "127.0.0.1:50002"
JOIN_ACK = "type=8 bytes=22"


def stamp(ms):
    return (START + timedelta(milliseconds=ms)).isoformat()


def write_log(folder, name, role, rows):
    with (folder / name).open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(HEADER)
        for ms, event, peer, task_id, detail in rows:
            writer.writerow([stamp(ms), role, event, peer, task_id, detail])


class AnalyzeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)

    def hub(self, rows):
        write_log(self.folder, "hub.csv", "hub", rows)

    def worker(self, number, rows):
        write_log(self.folder, "worker" + str(number) + ".csv", "worker", rows)

    def test_completion_time_is_first_dispatch_to_run_complete(self):
        self.hub([(100, "dispatch", A, 1, "attempt=1"),
                  (300, "dispatch", B, 2, "attempt=1"),
                  (1600, "run_complete", "", 0, "")])
        self.assertEqual(analyze.analyze(self.folder)["total_completion_time_ms"], 1500)

    def test_completion_time_is_unknown_for_an_unfinished_run(self):
        self.hub([(100, "dispatch", A, 1, "attempt=1")])
        self.assertIsNone(analyze.analyze(self.folder)["total_completion_time_ms"])

    def test_task_moved_to_another_worker_after_a_timeout_is_counted_once(self):
        self.hub([(0, "dispatch", A, 1, "attempt=1"),
                  (10, "lease_expired", A, 1, "attempt=1"),
                  (20, "dispatch", B, 1, "attempt=2"),
                  (30, "worker_dead", B, 1, "attempt=2"),
                  (40, "dispatch", A, 1, "attempt=3")])
        self.assertEqual(analyze.analyze(self.folder)["reassigned_task_count"], 1)

    def test_timed_out_task_given_back_to_the_same_worker_is_not_counted(self):
        self.hub([(0, "dispatch", A, 1, "attempt=1"),
                  (10, "dispatch_failed", A, 1, "attempt=1"),
                  (20, "dispatch", A, 1, "attempt=2"),
                  (30, "result", A, 1, "code=2"),
                  (40, "dispatch", B, 1, "attempt=3")])
        self.assertEqual(analyze.analyze(self.folder)["reassigned_task_count"], 0)

    def test_task_moved_after_an_error_is_not_counted(self):
        self.hub([(0, "dispatch", A, 1, "attempt=1"),
                  (10, "result", A, 1, "code=2"),
                  (20, "dispatch", B, 1, "attempt=2")])
        self.assertEqual(analyze.analyze(self.folder)["reassigned_task_count"], 0)

    def test_only_duplicate_results_are_counted(self):
        self.hub([(0, "result", A, 1, "code=0"),
                  (10, "result", A, 1, "code=1"),
                  (20, "result", A, 1, "code=1"),
                  (30, "result", B, 1, "code=2"),
                  (40, "duplicate_fragment", B, 1, "index=0")])
        self.assertEqual(analyze.analyze(self.folder)["duplicate_results_dropped"], 2)

    def test_idle_time_is_time_not_computing_from_join_to_completion(self):
        self.hub([(1000, "run_complete", "", 0, "")])
        self.worker(1, [(100, "recv", "hub", 0, JOIN_ACK),
                        (200, "compute_start", "hub", 1, ""),
                        (500, "compute_end", "hub", 1, ""),
                        (600, "compute_start", "hub", 2, ""),
                        (700, "compute_end", "hub", 2, ""),
                        (5000, "recv", "hub", 0, JOIN_ACK)])
        self.assertEqual(analyze.analyze(self.folder)["worker_idle_time_ms"], {"worker1": 500})

    def test_cancelled_computation_counts_as_busy(self):
        self.hub([(1000, "run_complete", "", 0, "")])
        self.worker(1, [(0, "recv", "hub", 0, JOIN_ACK),
                        (100, "compute_start", "hub", 1, ""),
                        (300, "compute_start", "hub", 2, ""),
                        (400, "compute_end", "hub", 2, "")])
        self.assertEqual(analyze.analyze(self.folder)["worker_idle_time_ms"], {"worker1": 700})

    def test_computing_past_completion_is_cut_off(self):
        self.hub([(1000, "run_complete", "", 0, "")])
        self.worker(1, [(0, "recv", "hub", 0, JOIN_ACK),
                        (900, "compute_start", "hub", 1, ""),
                        (1400, "compute_end", "hub", 1, "")])
        self.assertEqual(analyze.analyze(self.folder)["worker_idle_time_ms"], {"worker1": 900})

    def test_killed_worker_is_measured_up_to_its_exit_time(self):
        self.hub([(1000, "run_complete", "", 0, "")])
        self.worker(1, [(0, "recv", "hub", 0, JOIN_ACK),
                        (100, "compute_start", "hub", 1, "")])
        with (self.folder / "exits.csv").open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["worker", "timestamp"])
            writer.writerow(["worker1", stamp(400)])
        self.assertEqual(analyze.analyze(self.folder)["worker_idle_time_ms"], {"worker1": 100})

    def test_idle_time_is_unknown_without_a_join_or_an_end(self):
        self.hub([(100, "dispatch", A, 1, "attempt=1")])
        self.worker(1, [(0, "recv", "hub", 0, JOIN_ACK)])
        self.worker(2, [(0, "send", "hub", 0, "type=1 bytes=22")])
        idle = analyze.analyze(self.folder)["worker_idle_time_ms"]
        self.assertEqual(idle, {"worker1": None, "worker2": None})


if __name__ == "__main__":
    unittest.main()
