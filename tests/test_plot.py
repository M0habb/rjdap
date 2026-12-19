import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import plot


# Write one made-up run folder, the way run_experiments.py leaves it.
def make_run(root, scenario, seed, time_ms, status="PASS", range_size=5000, summary=True):
    folder = root / scenario / ("20261219_000000_seed" + str(seed))
    folder.mkdir(parents=True)
    metadata = {"scenario": scenario, "seed": seed, "config": {"range_size": range_size},
                "timers": {"lease_s": 3.0}, "source_sha256": {"server.py": "a"}}
    (folder / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    if summary:
        metrics = {"total_completion_time_ms": time_ms, "reassigned_task_count": 0,
                   "duplicate_results_dropped": 2,
                   "worker_idle_time_ms": {"worker1": 10, "worker2": None}}
        data = {"status": status, "problem": "", "metrics": metrics}
        (folder / "summary.json").write_text(json.dumps(data), encoding="utf-8")


def find(table, scenario, metric):
    for row in table:
        if row["scenario"] == scenario and row["metric"] == metric:
            return row
    return None


class ResultTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)

    def tearDown(self):
        self.temporary.cleanup()

    def test_min_median_max_and_variance_of_the_passed_runs(self):
        for seed, time_ms in ((1, 100), (2, 200), (3, 600)):
            make_run(self.root, "loss", seed, time_ms)
        row = find(plot.aggregate(plot.load_runs(self.root)), "loss", "completion_ms")
        self.assertEqual((row["runs"], row["failed"], row["min"], row["median"], row["max"]),
                         (3, 0, 100, 200, 600))
        self.assertEqual(row["variance"], 70000)

    def test_a_failed_run_is_listed_but_left_out_of_the_numbers(self):
        make_run(self.root, "delay", 1, 100)
        make_run(self.root, "delay", 2, 999999, status="FAIL")
        runs = plot.load_runs(self.root)
        row = find(plot.aggregate(runs), "delay", "completion_ms")
        self.assertEqual(len(runs), 2)
        self.assertEqual((row["runs"], row["failed"], row["max"], row["variance"]), (1, 1, 100, ""))

    def test_a_run_without_a_summary_counts_as_failed(self):
        make_run(self.root, "crash", 1, 0, summary=False)
        runs = plot.load_runs(self.root)
        self.assertEqual(runs[0]["status"], "FAIL")
        self.assertEqual(runs[0]["completion_ms"], None)

    def test_a_missing_idle_time_is_not_treated_as_zero(self):
        make_run(self.root, "baseline", 1, 100)
        table = plot.aggregate(plot.load_runs(self.root))
        self.assertEqual(find(table, "baseline", "idle_ms_worker1")["median"], 10)
        self.assertIsNone(find(table, "baseline", "idle_ms_worker2"))

    def test_runs_with_different_settings_are_reported(self):
        make_run(self.root, "baseline", 1, 100)
        make_run(self.root, "loss", 1, 100, range_size=9000)
        self.assertEqual(plot.different_settings(plot.load_runs(self.root)), ["config"])

    def test_the_csv_files_and_plots_are_written(self):
        make_run(self.root, "baseline", 1, 100)
        make_run(self.root, "loss", 1, 300)
        runs = plot.load_runs(self.root)
        plot.write_csv(self.root / "summary.csv", plot.trial_rows(runs))
        plot.write_csv(self.root / "aggregate.csv", plot.aggregate(runs))
        self.assertIn("idle_ms_worker1", (self.root / "summary.csv").read_text(encoding="utf-8"))
        self.assertIn("variance", (self.root / "aggregate.csv").read_text(encoding="utf-8"))
        try:
            import matplotlib
        except ImportError:
            self.skipTest("matplotlib is not installed")
        plot.draw(runs, self.root / "plots")
        names = sorted(path.name for path in (self.root / "plots").glob("*.png"))
        self.assertEqual(names, ["completion_time.png", "reassigned_and_duplicates.png", "worker_idle_time.png"])


if __name__ == "__main__":
    unittest.main()
