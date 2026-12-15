import os
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
APPLY = "scripts/netem_apply.sh"
CLEAR = "scripts/netem_clear.sh"


def bash_works():
    try:
        done = subprocess.run(["bash", "-c", "echo ok"], capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return done.stdout.strip() == "ok"


def run_script(script, *arguments):
    environment = dict(os.environ)
    environment["DRY_RUN"] = "1"
    done = subprocess.run(["bash", script] + list(arguments), cwd=ROOT, env=environment,
                          capture_output=True, text=True, timeout=30)
    return done.returncode, done.stdout.splitlines()


@unittest.skipUnless(bash_works(), "bash is not available")
class NetemScriptTests(unittest.TestCase):
    def test_scripts_use_unix_line_endings(self):
        for script in (APPLY, CLEAR):
            data = (ROOT / script).read_bytes()
            self.assertGreater(len(data), 0, script)
            self.assertNotIn(b"\r", data, script)

    def test_loss_profile_adds_ten_percent_loss_only(self):
        code, lines = run_script(APPLY, "loss")
        self.assertEqual(code, 0)
        self.assertEqual(lines, ["+ tc qdisc add dev lo root netem loss 10%",
                                 "+ tc qdisc show dev lo"])

    def test_loss_profile_accepts_a_seed(self):
        code, lines = run_script(APPLY, "loss", "9000", "5")
        self.assertEqual(code, 0)
        self.assertEqual(lines[0], "+ tc qdisc add dev lo root netem loss 10% seed 5")

    def test_delay_profile_delays_only_packets_sent_from_the_hub_port(self):
        code, lines = run_script(APPLY, "delay")
        self.assertEqual(code, 0)
        self.assertEqual(lines, [
            "+ tc qdisc add dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
            "+ tc qdisc add dev lo parent 1:3 handle 30: netem delay 150ms",
            "+ tc filter add dev lo protocol ip parent 1:0 prio 1 u32 match ip protocol 17 0xff"
            " match ip sport 9000 0xffff flowid 1:3",
            "+ tc qdisc show dev lo",
            "+ tc filter show dev lo"])

    def test_delay_profile_uses_the_port_given(self):
        code, lines = run_script(APPLY, "delay", "9001")
        self.assertEqual(code, 0)
        self.assertIn("match ip sport 9001 0xffff flowid 1:3", lines[2])

    def test_bad_arguments_are_refused_before_any_command_runs(self):
        for arguments in ([], ["both"], ["loss", "abc"], ["delay", "0"], ["delay", "70000"],
                          ["loss", "9000", "x"]):
            code, lines = run_script(APPLY, *arguments)
            self.assertEqual(code, 2, arguments)
            self.assertEqual(lines, [], arguments)

    def test_clear_removes_the_root_qdisc(self):
        code, lines = run_script(CLEAR)
        self.assertEqual(code, 0)
        self.assertEqual(lines, ["+ tc qdisc del dev lo root", "+ tc qdisc show dev lo"])


if __name__ == "__main__":
    unittest.main()
