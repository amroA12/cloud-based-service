"""Performance evaluation: run the same job on 1, 2, 4 and 8 workers.

Usage (on the master instance):
    python bench.py --job <id of a completed job> [--workers 1 2 4 8] [--repeats 3]

Every configuration is run --repeats times with the same dataset, the same tasks
and the same number of partitions. The average time of every task is used to
compute speedup (T1 / Tn) and efficiency (speedup / n). Results are saved to
s3://<bucket>/benchmarks/<benchmark id>/.
"""
import argparse
import copy
import io
import json
import os
import sys
from datetime import datetime, timezone

import config
import helpers
import sparkrun


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def average_times(runs):
    """runs: list of {"workers", "repeat", "tasks": {task: seconds}, "total": seconds}.
    Returns {task: {workers: average seconds}} (the key "total" holds the whole job)."""
    sums = {}
    for r in runs:
        items = dict(r["tasks"])
        items["total"] = r["total"]
        for task, sec in items.items():
            if sec is None:
                continue
            sums.setdefault(task, {}).setdefault(r["workers"], []).append(float(sec))
    return {t: {n: sum(v) / len(v) for n, v in by_n.items()} for t, by_n in sums.items()}


def results_tables(runs):
    """{task: rows with workers, seconds, speedup, efficiency}."""
    out = {}
    for task, times in average_times(runs).items():
        if 1 in times:
            out[task] = helpers.speedup_table(times)
    return out


def runs_csv(runs):
    lines = ["workers,repeat,task,seconds"]
    for r in runs:
        for task, sec in list(r["tasks"].items()) + [("total", r["total"])]:
            lines.append(f"{r['workers']},{r['repeat']},{task},{sec}")
    return "\n".join(lines) + "\n"


def tables_csv(tables):
    lines = ["task,workers,avg_seconds,speedup,efficiency"]
    for task, rows in tables.items():
        for row in rows:
            lines.append(f"{task},{row['workers']},{row['seconds']},{row['speedup']},{row['efficiency']}")
    return "\n".join(lines) + "\n"


def charts_png(tables):
    """One figure: execution time and speedup against the number of workers."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4))
    for task, rows in tables.items():
        xs = [r["workers"] for r in rows]
        ax1.plot(xs, [r["seconds"] for r in rows], marker="o", label=task)
        ax2.plot(xs, [r["speedup"] for r in rows], marker="o", label=task)
    all_x = sorted({r["workers"] for rows in tables.values() for r in rows})
    ax2.plot(all_x, all_x, linestyle="--", color="gray", label="ideal")
    ax1.set(title="Execution time", xlabel="Workers", ylabel="Seconds", xticks=all_x)
    ax2.set(title="Speedup", xlabel="Workers", ylabel="T1 / Tn", xticks=all_x)
    ax1.grid(alpha=0.3)
    ax2.grid(alpha=0.3)
    ax2.legend()
    fig.tight_layout()
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=150)
    plt.close(fig)
    return buf.getvalue()


def main():
    import cloud

    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True, help="id of a completed job to repeat")
    ap.add_argument("--workers", type=int, nargs="+", default=config.WORKER_CHOICES)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--id", default=None, help="benchmark id (made automatically if empty)")
    args = ap.parse_args()

    workers = sorted(set(args.workers))
    if 1 not in workers:
        sys.exit("The list of workers must include 1 (the baseline).")
    base = cloud.get_job(args.job)
    if base is None:
        sys.exit(f"Job {args.job} not found.")
    base_cfg = json.loads(base["config"])
    sparkrun.check_workers(max(workers))

    bid = args.id or helpers.new_id("bench")
    prefix = f"benchmarks/{bid}"
    doc = {
        "benchmark_id": bid, "base_job": args.job, "dataset_name": base.get("dataset_name", ""),
        "tasks": list(base_cfg.get("tasks", {}).keys()), "workers": workers, "repeats": args.repeats,
        "partitions": config.PARTITIONS, "cores_per_worker": config.CORES_PER_WORKER,
        "status": "running", "started_at": now_iso(), "done": 0, "total": len(workers) * args.repeats,
        "error": "",
    }
    cloud.write_text(f"{prefix}/benchmark.json", json.dumps(doc, indent=2))

    runs = []
    try:
        for n in workers:
            for r in range(1, args.repeats + 1):
                run_id = f"{bid}-w{n}-r{r}"
                cfg = copy.deepcopy(base_cfg)
                cfg.update({
                    "job_id": run_id, "workers": n, "partitions": config.PARTITIONS,
                    "output_prefix": f"s3://{config.BUCKET}/{prefix}/runs/{run_id}",
                    "write_prepared": False,
                })
                cfg_uri = cloud.write_text(f"{prefix}/runs/{run_id}/config.json", json.dumps(cfg))
                print(f"[{now_iso()}] {run_id}: running on {n} worker(s)...", flush=True)
                code, tail = sparkrun.run_spark(run_id, cfg_uri, n,
                                                os.path.join(config.LOG_DIR, f"{run_id}.log"))
                summary = cloud.read_json(f"{prefix}/runs/{run_id}/summary.json")
                if code != 0 or summary is None:
                    raise RuntimeError(f"{run_id} failed: {sparkrun.error_from_tail(tail)}")
                tasks = {t["task"]: t["seconds"] for t in summary["tasks"] if t["status"] == "ok"}
                runs.append({"workers": n, "repeat": r, "tasks": tasks, "total": summary["total_seconds"]})
                print(f"    tasks={tasks} total={summary['total_seconds']}s", flush=True)
                doc["done"] += 1
                cloud.write_text(f"{prefix}/benchmark.json", json.dumps(doc, indent=2))
                cloud.write_text(f"{prefix}/runs.csv", runs_csv(runs))

        tables = results_tables(runs)
        cloud.write_text(f"{prefix}/results.json", json.dumps(tables, indent=2))
        cloud.write_text(f"{prefix}/results.csv", tables_csv(tables))
        cloud._s3().put_object(Bucket=config.BUCKET, Key=f"{prefix}/charts.png", Body=charts_png(tables))
        doc["status"] = "completed"
        for task, rows in tables.items():
            print(f"\n{task}")
            for row in rows:
                print(f"  {row['workers']} workers: {row['seconds']} s  speedup={row['speedup']}  "
                      f"efficiency={row['efficiency']}")
    except Exception as e:
        doc["status"] = "failed"
        doc["error"] = str(e)
        print(f"ERROR: {e}", flush=True)
    doc["ended_at"] = now_iso()
    cloud.write_text(f"{prefix}/benchmark.json", json.dumps(doc, indent=2))
    sys.exit(0 if doc["status"] == "completed" else 1)


if __name__ == "__main__":
    main()
