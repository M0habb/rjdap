import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "src"))

import run_experiments


def options(scenario, seed=1):
    return run_experiments.parse_args(["--scenario", scenario, "--seed", str(seed), "--range-size", "5000"])


# Stands in for the real machine: it records what would have been started.
class FakeMachine:
    def __init__(self, qdisc="qdisc noqueue 0: root", apply_code=0, capture_works=True, run_code=0):
        self.qdisc = qdisc
        self.apply_code = apply_code
        self.capture_works = capture_works
        self.run_code = run_code
        self.steps = []

    def read_qdisc(self):
        return self.qdisc

    def apply(self, command):
        self.steps.append("apply")
        return self.apply_code

    def clear(self):
        self.steps.append("clear")

    def start_capture(self, command, folder):
        self.steps.append("capture")
        if self.capture_works:
            return "tcpdump"
        return None

    def stop_capture(self, capture):
        self.steps.append("stop_capture")

    def run(self, command, folder, timeout):
        self.steps.append("run")
        return self.run_code


class CommandTests(unittest.TestCase):
    def test_only_loss_and_delay_use_netem(self):
        for scenario in ("baseline", "crash"):
            self.assertIsNone(run_experiments.netem_command(options(scenario)))
        self.assertEqual(run_experiments.netem_command(options("loss", 3))[1:],
                         ["scripts/netem_apply.sh", "loss", "9000", "3"])
        self.assertEqual(run_experiments.netem_command(options("delay"))[1:],
                         ["scripts/netem_apply.sh", "delay", "9000"])

    def test_the_capture_takes_the_hub_port_on_loopback(self):
        command = run_experiments.capture_command(options("baseline"), Path("x"))
        self.assertEqual(command[:4], ["tcpdump", "-i", "lo", "-Z"])
        self.assertEqual(command[-3:], ["udp", "port", "9000"])
        self.assertIn(str(Path("x") / "capture.pcap"), command)

    def test_each_scenario_starts_the_right_runner_with_the_same_settings(self):
        for scenario in run_experiments.SCENARIOS:
            command = run_experiments.run_command(options(scenario, 2), Path("x"))
            name = "run_crash.py" if scenario == "crash" else "run_baseline.py"
            self.assertEqual(Path(command[1]).name, name)
            self.assertEqual(command[command.index("--range-size") + 1], "5000")
            self.assertEqual(command[command.index("--port") + 1], "9000")
            self.assertEqual("--seed" in command, scenario == "crash")


class TrialTests(unittest.TestCase):
    def trial(self, scenario, machine):
        with tempfile.TemporaryDirectory() as folder:
            return run_experiments.run_trial(options(scenario), Path(folder), machine)

    def test_a_loss_run_adds_captures_runs_and_cleans_up_in_order(self):
        machine = FakeMachine()
        self.assertEqual(self.trial("loss", machine), "")
        self.assertEqual(machine.steps, ["apply", "capture", "run", "stop_capture", "clear"])

    def test_a_baseline_run_never_touches_netem(self):
        machine = FakeMachine()
        self.trial("baseline", machine)
        self.assertEqual(machine.steps, ["capture", "run", "stop_capture"])

    def test_a_leftover_impairment_stops_the_run(self):
        machine = FakeMachine(qdisc="qdisc netem 8001: root loss 10%")
        self.assertIn("loopback", self.trial("baseline", machine))
        self.assertEqual(machine.steps, [])

    def test_a_failed_apply_runs_nothing(self):
        machine = FakeMachine(apply_code=1)
        self.assertIn("netem", self.trial("delay", machine))
        self.assertEqual(machine.steps, ["apply"])

    def test_a_failed_capture_still_removes_netem(self):
        machine = FakeMachine(capture_works=False)
        self.assertIn("tcpdump", self.trial("loss", machine))
        self.assertEqual(machine.steps, ["apply", "capture", "clear"])

    def test_a_failed_run_is_reported_and_cleaned_up(self):
        machine = FakeMachine(run_code=1)
        self.assertIn("exit code 1", self.trial("loss", machine))
        self.assertEqual(machine.steps[-2:], ["stop_capture", "clear"])

    def test_the_watchdog_is_reported(self):
        machine = FakeMachine(run_code=None)
        self.assertIn("watchdog", self.trial("baseline", machine))


class MetadataTests(unittest.TestCase):
    def test_the_settings_are_saved_with_the_run(self):
        data = run_experiments.metadata(options("loss", 4), Path("x"))
        text = json.dumps(data)
        self.assertEqual(data["scenario"], "loss")
        self.assertEqual(data["seed"], 4)
        self.assertEqual(data["config"]["range_size"], 5000)
        self.assertEqual(data["config"]["max_inflight"], 4)
        self.assertEqual(data["timers"]["lease_s"], 3.0)
        self.assertEqual(data["timers"]["initial_rto_s"], 0.2)
        self.assertEqual(len(data["source_sha256"]["rtt.py"]), 64)
        self.assertIn("netem_apply.sh", text)
        self.assertIn("tcpdump", text)


if __name__ == "__main__":
    unittest.main()
