# Collect the saved runs into summary.csv and aggregate.csv, and draw the plots.
# usage: python scripts/plot.py [--results results/official]
import argparse
import csv
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCENARIOS = ("baseline", "crash", "loss", "delay")
WORKERS = ("worker1", "worker2", "worker3", "worker4")
METRICS = ("completion_ms", "reassigned", "duplicates") + tuple("idle_ms_" + name for name in WORKERS)
COLOR = "#2a78d6"    # one measure per chart, so one colour


def read_json(path):
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def load_run(folder, scenario):
    # A run that was interrupted has no summary.json: it still counts, as a failure.
    metadata = read_json(folder / "metadata.json") or {}
    summary = read_json(folder / "summary.json")
    if summary is None:
        summary = {"status": "FAIL", "problem": "no summary.json", "metrics": None}
    metrics = summary["metrics"] or {}
    run = {
        "scenario": scenario,
        "seed": metadata.get("seed"),
        "status": summary["status"],
        "problem": summary["problem"],
        "folder": folder.name,
        "completion_ms": metrics.get("total_completion_time_ms"),
        "reassigned": metrics.get("reassigned_task_count"),
        "duplicates": metrics.get("duplicate_results_dropped"),
    }
    idle = metrics.get("worker_idle_time_ms", {})
    for name in WORKERS:
        run["idle_ms_" + name] = idle.get(name)
    run["metadata"] = metadata
    return run


def load_runs(results):
    runs = []
    for scenario in SCENARIOS:
        for folder in sorted((results / scenario).glob("*")):
            if folder.is_dir():
                runs.append(load_run(folder, scenario))
    return runs


def passed_values(runs, scenario, metric):
    values = []
    for run in runs:
        if run["scenario"] == scenario and run["status"] == "PASS" and run[metric] is not None:
            values.append(run[metric])
    return values


def aggregate(runs):
    table = []
    for scenario in SCENARIOS:
        failed = 0
        for run in runs:
            if run["scenario"] == scenario and run["status"] != "PASS":
                failed = failed + 1
        for metric in METRICS:
            values = passed_values(runs, scenario, metric)
            if len(values) == 0:
                continue
            variance = ""    # one run has no variance
            if len(values) > 1:
                variance = statistics.variance(values)    # sample variance
            table.append({"scenario": scenario, "metric": metric, "runs": len(values), "failed": failed,
                          "min": min(values), "median": statistics.median(values), "max": max(values),
                          "variance": variance})
    return table


def different_settings(runs):
    # All official runs must use the same settings and code.
    names = []
    for name in ("config", "timers", "source_sha256"):
        seen = set()
        for run in runs:
            if run["status"] == "PASS":
                seen.add(json.dumps(run["metadata"].get(name), sort_keys=True))
        if len(seen) > 1:
            names.append(name)
    return names


def trial_rows(runs):
    rows = []
    for run in runs:
        row = dict(run)
        del row["metadata"]
        rows.append(row)
    return rows


def write_csv(path, rows):
    if len(rows) == 0:
        return
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


# One panel: a dot for every passed run and a short line at the median of each scenario.
def draw_panel(axes, runs, metrics, title, unit, divide):
    for position, scenario in enumerate(SCENARIOS):
        values = []
        for metric in metrics:
            for value in passed_values(runs, scenario, metric):
                values.append(value / divide)
        if len(values) == 0:
            continue
        # Spread the dots sideways so equal values do not hide each other.
        places = []
        for number in range(len(values)):
            places.append(position + (number % 5 - 2) * 0.06)
        axes.scatter(places, values, color=COLOR, s=36, edgecolors="white", linewidths=1, zorder=3)
        median = statistics.median(values)
        axes.hlines(median, position - 0.25, position + 0.25, color="#333333", linewidth=2, zorder=4)
        axes.annotate("{:g}".format(round(median, 1)), (position + 0.27, median), va="center", fontsize=9)
    axes.set_xticks(range(len(SCENARIOS)), SCENARIOS)
    axes.set_xlim(-0.5, len(SCENARIOS) - 0.3)
    axes.set_ylim(bottom=0)
    axes.margins(y=0.15)
    axes.set_title(title)
    axes.set_ylabel(unit)
    axes.grid(axis="y", color="#e5e5e5")
    axes.set_axisbelow(True)
    axes.spines[["top", "right"]].set_visible(False)


def draw(runs, folder):
    from matplotlib.figure import Figure    # here, so the CSV files work without matplotlib
    from matplotlib.ticker import MaxNLocator

    folder.mkdir(parents=True, exist_ok=True)
    note = "dots: passed runs, line: median"

    figure = Figure(figsize=(7, 4.5), layout="constrained")
    draw_panel(figure.subplots(), runs, ["completion_ms"], "Total completion time", "seconds", 1000)
    figure.supxlabel(note, fontsize=9)
    figure.savefig(folder / "completion_time.png", dpi=150)

    # Two panels because the two counts have different sizes.
    figure = Figure(figsize=(11, 4.5), layout="constrained")
    left, right = figure.subplots(1, 2)
    draw_panel(left, runs, ["reassigned"], "Reassigned tasks", "tasks", 1)
    draw_panel(right, runs, ["duplicates"], "Duplicate results dropped", "results", 1)
    left.yaxis.set_major_locator(MaxNLocator(integer=True))    # whole tasks only
    right.yaxis.set_major_locator(MaxNLocator(integer=True))
    figure.supxlabel(note, fontsize=9)
    figure.savefig(folder / "reassigned_and_duplicates.png", dpi=150)

    figure = Figure(figsize=(7, 4.5), layout="constrained")
    idle = ["idle_ms_" + name for name in WORKERS]
    draw_panel(figure.subplots(), runs, idle, "Idle time of each worker", "seconds", 1000)
    figure.supxlabel("dots: one worker in one passed run, line: median", fontsize=9)
    figure.savefig(folder / "worker_idle_time.png", dpi=150)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", type=Path, default=ROOT / "results" / "official")
    args = parser.parse_args()

    runs = load_runs(args.results)
    if len(runs) == 0:
        raise SystemExit("no runs found in " + str(args.results))
    write_csv(args.results / "summary.csv", trial_rows(runs))
    write_csv(args.results / "aggregate.csv", aggregate(runs))
    draw(runs, args.results / "plots")

    changed = different_settings(runs)
    if len(changed) > 0:
        print("WARNING: passed runs differ in " + ", ".join(changed) + "; do not compare them")
    print("runs=" + str(len(runs)) + " written to " + str(args.results))


if __name__ == "__main__":
    main()
