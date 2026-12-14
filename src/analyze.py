import argparse
import csv
from datetime import datetime
from pathlib import Path

import protocol as p

TIMEOUT_EVENTS = ("lease_expired", "worker_dead", "dispatch_failed")


def read_log(path):
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def read_time(row):
    return datetime.fromisoformat(row["timestamp"])


def milliseconds(start, end):
    return round((end - start).total_seconds() * 1000)


def find_time(rows, event):
    for row in rows:
        if row["event"] == event:
            return read_time(row)
    return None


def count_reassigned(hub_rows):
    timed_out = {}
    reassigned = set()
    for row in hub_rows:
        task_id = row["task_id"]
        if row["event"] in TIMEOUT_EVENTS and task_id != "0":
            timed_out[task_id] = row["peer"]
        elif row["event"] == "dispatch" and task_id in timed_out:
            if row["peer"] != timed_out[task_id]:
                reassigned.add(task_id)
            del timed_out[task_id]
    return len(reassigned)


def count_duplicates(hub_rows):
    count = 0
    for row in hub_rows:
        if row["event"] == "result" and row["detail"] == "code=" + str(p.ACK_DUPLICATE):
            count = count + 1
    return count


def find_join_time(rows):
    for row in rows:
        if row["event"] == "recv" and row["detail"].startswith("type=" + str(p.JOIN_ACK) + " "):
            return read_time(row)
    return None


def idle_time(rows, run_end, exit_time):
    start = find_join_time(rows)
    end = run_end
    if exit_time is not None and (end is None or exit_time < end):
        end = exit_time
    if start is None or end is None:
        return None

    busy = 0
    computing_since = None
    for row in rows:
        if row["event"] == "compute_start" and computing_since is None:
            computing_since = read_time(row)
        elif row["event"] == "compute_end" and computing_since is not None:
            if computing_since < end:
                busy = busy + milliseconds(computing_since, min(read_time(row), end))
            computing_since = None
    if computing_since is not None and computing_since < end:
        busy = busy + milliseconds(computing_since, end)
    return milliseconds(start, end) - busy


def read_exits(folder):
    exits = {}
    path = folder / "exits.csv"
    if path.exists():
        for row in read_log(path):
            exits[row["worker"]] = read_time(row)
    return exits


def analyze(folder):
    hub_rows = read_log(folder / "hub.csv")
    first_dispatch = find_time(hub_rows, "dispatch")
    run_end = find_time(hub_rows, "run_complete")
    completion = None
    if first_dispatch is not None and run_end is not None:
        completion = milliseconds(first_dispatch, run_end)

    exits = read_exits(folder)
    idle = {}
    for path in sorted(folder.glob("worker*.csv")):
        idle[path.stem] = idle_time(read_log(path), run_end, exits.get(path.stem))

    return {
        "total_completion_time_ms": completion,
        "reassigned_task_count": count_reassigned(hub_rows),
        "duplicate_results_dropped": count_duplicates(hub_rows),
        "worker_idle_time_ms": idle,
    }


def show(value):
    if value is None:
        return "unavailable"
    return str(value)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    if not (args.folder / "hub.csv").exists():
        raise SystemExit("no hub.csv in " + str(args.folder))

    metrics = analyze(args.folder)
    for name in ("total_completion_time_ms", "reassigned_task_count", "duplicate_results_dropped"):
        print(name + "=" + show(metrics[name]))
    for worker, idle in metrics["worker_idle_time_ms"].items():
        print("worker_idle_time_ms " + worker + "=" + show(idle))


if __name__ == "__main__":
    main()
