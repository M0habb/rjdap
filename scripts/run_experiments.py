# One experiment run: netem, packet capture, the Hub and Workers, saved settings, cleanup.
# Linux only:  sudo python3 scripts/run_experiments.py --scenario loss --seed 1 --range-size N
import argparse
import hashlib
import json
import os
import platform
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
sys.path.insert(0, str(SRC))

import analyze
import protocol as p
import rtt
import server
import worker

SCENARIOS = ("baseline", "crash", "loss", "delay")
MAX_INFLIGHT = 4    # the Hub's default; the run scripts do not change it


def parse_args(arguments=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=SCENARIOS, required=True)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--range-size", type=int, required=True)
    parser.add_argument("--tasks", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--k", type=int, default=p.TOP_K)
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--grace", type=float, default=server.GRACE)
    parser.add_argument("--timeout", type=float, default=1200.0, help="watchdog for one run, seconds")
    parser.add_argument("--results", type=Path, default=ROOT / "results" / "official")
    return parser.parse_args(arguments)


def netem_command(args):
    if args.scenario == "loss":
        return ["bash", "scripts/netem_apply.sh", "loss", str(args.port), str(args.seed)]
    if args.scenario == "delay":
        return ["bash", "scripts/netem_apply.sh", "delay", str(args.port)]
    return None


def capture_command(args, folder):
    # -Z root: otherwise tcpdump drops its rights and may not be able to write the file.
    return ["tcpdump", "-i", "lo", "-Z", "root", "-U", "-w", str(folder / "capture.pcap"),
            "udp", "port", str(args.port)]


def run_command(args, folder):
    name = "run_baseline.py"
    if args.scenario == "crash":
        name = "run_crash.py"
    command = [sys.executable, str(ROOT / "scripts" / name), "--port", str(args.port),
               "--tasks", str(args.tasks), "--workers", str(args.workers), "--k", str(args.k),
               "--range-size", str(args.range_size), "--grace", str(args.grace),
               "--results", str(folder)]
    if args.scenario == "crash":
        command = command + ["--seed", str(args.seed)]
    return command


def git_output(*arguments):
    # "unknown" when this copy has no git history, or git refuses to read it under sudo.
    try:
        done = subprocess.run(["git"] + list(arguments), cwd=ROOT, capture_output=True, text=True)
    except OSError:
        return "unknown"
    if done.returncode != 0:
        return "unknown"
    return done.stdout.strip()


def source_hashes():
    # Identifies the code that ran, even without git.
    hashes = {}
    for path in sorted(SRC.glob("*.py")):
        hashes[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes


def timers():
    return {
        "initial_rto_s": rtt.INITIAL_RTO, "min_rto_s": rtt.MIN_RTO, "max_rto_s": rtt.MAX_RTO,
        "rto_margin_s": rtt.MARGIN,
        "dispatch_sends": server.DISPATCH_SENDS, "result_sends": worker.RESULT_SENDS,
        "join_sends": worker.JOIN_SENDS, "lease_s": server.LEASE, "liveness_s": server.LIVENESS,
        "active_heartbeat_s": worker.ACTIVE_HEARTBEAT, "idle_heartbeat_s": worker.IDLE_HEARTBEAT,
        "nack_wait_s": server.NACK_WAIT, "nack_rounds": server.NACK_ROUNDS,
        "record_lifetime_s": server.RECORD_LIFETIME, "setup_deadline_s": server.SETUP_DEADLINE,
    }


def metadata(args, folder):
    return {
        "scenario": args.scenario,
        "seed": args.seed,
        "started": datetime.now(timezone.utc).isoformat(),
        "git_commit": git_output("rev-parse", "HEAD"),
        "git_changes": git_output("status", "--short"),
        "source_sha256": source_hashes(),
        "system": platform.platform(),
        "python": platform.python_version(),
        "cpus": os.cpu_count(),
        "config": {"tasks": args.tasks, "workers": args.workers, "k": args.k,
                   "range_size": args.range_size, "max_inflight": MAX_INFLIGHT, "port": args.port,
                   "grace_s": args.grace, "watchdog_s": args.timeout},
        "timers": timers(),
        "commands": {"netem": netem_command(args), "capture": capture_command(args, folder),
                     "run": run_command(args, folder)},
    }


# Everything that touches the real computer is here, so the tests can replace it.
class Machine:
    def read_qdisc(self):
        done = subprocess.run(["tc", "-s", "qdisc", "show", "dev", "lo"], capture_output=True, text=True)
        return done.stdout

    def apply(self, command):
        return subprocess.run(command, cwd=ROOT).returncode

    def clear(self):
        subprocess.run(["bash", "scripts/netem_clear.sh"], cwd=ROOT)

    def start_capture(self, command, folder):
        with (folder / "tcpdump.txt").open("w") as file:
            capture = subprocess.Popen(command, stderr=file, start_new_session=True)
        time.sleep(1.0)
        if capture.poll() is not None:
            return None
        return capture

    def stop_capture(self, capture):
        capture.send_signal(signal.SIGINT)    # lets tcpdump finish the file
        try:
            capture.wait(timeout=10)
        except subprocess.TimeoutExpired:
            capture.kill()

    def run(self, command, folder, timeout):
        # Returns the exit code, or None if the watchdog had to end the run.
        with (folder / "output.txt").open("w") as file:
            process = subprocess.Popen(command, cwd=ROOT, stdout=file, stderr=subprocess.STDOUT,
                                       start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)    # the Hub and Workers too
                process.wait()


def run_trial(args, folder, machine):
    # Returns "" on success, otherwise why the run failed.
    if "noqueue" not in machine.read_qdisc():
        return "loopback already has a netem or other qdisc; run scripts/netem_clear.sh"

    netem = netem_command(args)
    if netem is not None and machine.apply(netem) != 0:
        return "netem could not be applied"    # netem_apply.sh removes its own partial setup

    try:
        capture = machine.start_capture(capture_command(args, folder), folder)
        if capture is None:
            return "tcpdump did not start, see tcpdump.txt"
        try:
            code = machine.run(run_command(args, folder), folder, args.timeout)
        finally:
            machine.stop_capture(capture)
        # The netem counters (packets dropped) are lost once the qdisc is removed.
        (folder / "qdisc_after.txt").write_text(machine.read_qdisc(), encoding="utf-8")
    finally:
        if netem is not None:
            machine.clear()

    if code is None:
        return "watchdog: the run did not finish in " + str(args.timeout) + " seconds"
    if code != 0:
        return "the run script ended with exit code " + str(code) + ", see output.txt"
    return ""


def read_metrics(folder):
    # The run script makes one folder of logs inside ours.
    for path in folder.glob("*/hub.csv"):
        return analyze.analyze(path.parent)
    return None


def give_back(path):
    # sudo makes root own the results; hand them back to the person who ran it.
    if "SUDO_UID" not in os.environ:
        return
    user = int(os.environ["SUDO_UID"])
    group = int(os.environ["SUDO_GID"])
    for item in [path] + list(path.rglob("*")):
        os.chown(item, user, group)


def main():
    args = parse_args()
    if not sys.platform.startswith("linux") or os.geteuid() != 0:
        raise SystemExit("run this on Linux with sudo")

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    folder = args.results.resolve() / args.scenario / (stamp + "_seed" + str(args.seed))
    folder.mkdir(parents=True)
    (folder / "metadata.json").write_text(json.dumps(metadata(args, folder), indent=2), encoding="utf-8")

    problem = run_trial(args, folder, Machine())

    summary = {"status": "PASS", "problem": problem, "metrics": read_metrics(folder)}
    if problem != "":
        summary["status"] = "FAIL"
    (folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    give_back(args.results.resolve())

    print(summary["status"], args.scenario, "seed=" + str(args.seed), problem, "folder=" + str(folder))
    if problem != "":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
