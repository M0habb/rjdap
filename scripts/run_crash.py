import argparse
import csv
import random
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


def accepted_count(hub_path):
    if not hub_path.exists():
        return 0
    count = 0
    for row in analyze.read_log(hub_path):
        if row["event"] == "result" and row["detail"] == "code=" + str(p.ACK_ACCEPTED):
            count = count + 1
    return count


def open_task(worker_path):
    if not worker_path.exists():
        return None
    task = None
    for row in analyze.read_log(worker_path):
        if row["event"] == "compute_start":
            task = row["task_id"]
        elif row["event"] == "compute_end":
            task = None
    return task


def pick_threshold(seed, tasks):
    generator = random.Random(seed)
    return int(tasks * generator.uniform(0.2, 0.6))


def write_exit(folder, name, moment):
    with (folder / "exits.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["worker", "timestamp"])
        writer.writerow([name, moment.isoformat()])


def dispatches_after_expiry(hub_path, worker_id):
    address = None
    expired = False
    count = 0
    for row in analyze.read_log(hub_path):
        if row["event"] == "join" and row["detail"] == "worker_id=" + str(worker_id):
            address = row["peer"]
        elif address is not None and row["event"] in analyze.TIMEOUT_EVENTS and row["peer"] == address:
            expired = True
        elif expired and row["event"] == "dispatch" and row["peer"] == address:
            count = count + 1
    return count


def kill_first_worker(hub, worker, folder, threshold):
    hub_log = folder / "hub.csv"
    worker_log = folder / "worker1.csv"
    reached = False
    while hub.poll() is None:
        if not reached and accepted_count(hub_log) >= threshold:
            reached = True
        if reached:
            task = open_task(worker_log)
            if task is not None:
                worker.kill()
                worker.wait()
                write_exit(folder, "worker1", datetime.now(timezone.utc))
                return task
        time.sleep(0.005)
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9002)
    parser.add_argument("--tasks", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--k", type=int, default=32)
    parser.add_argument("--range-size", type=int, default=700000)
    parser.add_argument("--grace", type=float, default=6.5)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--results", type=Path, default=ROOT / "results" / "crash")
    args = parser.parse_args()

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    folder = args.results.resolve() / (stamp + "_seed" + str(args.seed))
    folder.mkdir(parents=True)
    stop_file = folder / "stop"
    threshold = pick_threshold(args.seed, args.tasks)

    hub = subprocess.Popen(
        [sys.executable, str(SRC / "server.py"), "--port", str(args.port),
         "--tasks", str(args.tasks), "--workers", str(args.workers), "--k", str(args.k),
         "--range-size", str(args.range_size), "--grace", str(args.grace),
         "--log", str(folder / "hub.csv")],
        stdout=subprocess.PIPE, text=True)
    workers = []
    killed_task = None
    try:
        ready = hub.stdout.readline().strip()
        if not ready.startswith("HUB_READY"):
            raise SystemExit("the Hub did not start")
        for number in range(1, args.workers + 1):
            workers.append(subprocess.Popen(
                [sys.executable, str(SRC / "worker.py"), "--port", str(args.port), "--k", str(args.k),
                 "--log", str(folder / ("worker" + str(number) + ".csv")),
                 "--stop-file", str(stop_file)],
                stdout=subprocess.DEVNULL))
        killed_task = kill_first_worker(hub, workers[0], folder, threshold)
        output = hub.communicate(timeout=900)[0]
        print(output, end="")
    finally:
        stop_file.touch()
        for worker in workers:
            try:
                worker.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker.kill()
        if hub.poll() is None:
            hub.kill()

    print("seed=" + str(args.seed) + " kill_after_accepted=" + str(threshold)
          + " killed_task=" + str(killed_task))
    problems = []
    if killed_task is None:
        problems.append("Worker 1 was never killed")
    elif open_task(folder / "worker1.csv") != killed_task:
        problems.append("Worker 1 was not computing when it died")
    if hub.returncode != 0 or "HUB_COMPLETE tasks=" + str(args.tasks) + " " not in output:
        problems.append("the Hub did not complete every task")
    metrics = analyze.analyze(folder)
    if metrics["reassigned_task_count"] < 1:
        problems.append("no task was reassigned to another Worker")
    later = dispatches_after_expiry(folder / "hub.csv", 1)
    if later > 0:
        problems.append("the Hub sent " + str(later) + " task(s) to the dead Worker after it expired")

    print("completion_ms=" + str(metrics["total_completion_time_ms"])
          + " reassigned=" + str(metrics["reassigned_task_count"])
          + " duplicates=" + str(metrics["duplicate_results_dropped"]))
    if len(problems) > 0:
        raise SystemExit("CRASH_FAIL: " + "; ".join(problems) + " logs=" + str(folder))
    print("CRASH_PASS killed_task=" + str(killed_task) + " logs=" + str(folder))


if __name__ == "__main__":
    main()
