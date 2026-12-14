import argparse
import csv
import subprocess
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"


def count_compute_starts(folder, workers):
    starts = []
    for number in range(1, workers + 1):
        path = folder / ("worker" + str(number) + ".csv")
        with path.open(newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                if row["event"] == "compute_start":
                    starts.append(row["task_id"])
    return starts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9001)
    parser.add_argument("--tasks", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--k", type=int, default=32)
    parser.add_argument("--range-size", type=int, default=20000)
    parser.add_argument("--grace", type=float, default=6.5)
    parser.add_argument("--results", type=Path, default=ROOT / "results" / "baseline")
    args = parser.parse_args()

    folder = args.results.resolve() / datetime.now().strftime("%Y%m%d_%H%M%S")
    folder.mkdir(parents=True)
    stop_file = folder / "stop"

    hub = subprocess.Popen(
        [sys.executable, str(SRC / "server.py"), "--port", str(args.port),
         "--tasks", str(args.tasks), "--workers", str(args.workers), "--k", str(args.k),
         "--range-size", str(args.range_size), "--grace", str(args.grace),
         "--log", str(folder / "hub.csv")],
        stdout=subprocess.PIPE, text=True)
    workers = []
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

    if hub.returncode != 0 or "HUB_COMPLETE tasks=" + str(args.tasks) + " " not in output:
        raise SystemExit("BASELINE_FAIL: the Hub did not complete every task")
    starts = count_compute_starts(folder, args.workers)
    repeated = len(starts) - len(set(starts))
    print("BASELINE_PASS tasks=" + str(args.tasks) + " compute_starts=" + str(len(starts))
          + " duplicate_executions=" + str(repeated) + " logs=" + str(folder))


if __name__ == "__main__":
    main()
