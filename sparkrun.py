"""Submit Spark jobs to our Spark standalone cluster on EC2.

The app (and the benchmark) run on the master instance. A job is started with
spark-submit in client mode; the number of workers is controlled by giving every
executor all the cores of one worker (spark.executor.cores) and capping the total
cores of the application (spark.cores.max = workers * cores_per_worker).
"""
import json
import os
import subprocess
import sys
import urllib.request
from collections import deque
from datetime import datetime, timezone

import config

JOB_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark", "job.py")


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def build_command(job_id, config_uri, workers):
    workers = int(workers)
    if workers < 1:
        raise ValueError("The number of workers must be at least 1.")
    cores = config.CORES_PER_WORKER
    return [
        os.path.join(config.SPARK_HOME, "bin", "spark-submit"),
        "--master", config.SPARK_MASTER,
        "--deploy-mode", "client",
        "--name", f"{job_id} ({workers} workers)",
        "--driver-memory", config.DRIVER_MEMORY,
        "--conf", f"spark.executor.cores={cores}",
        "--conf", f"spark.cores.max={workers * cores}",
        "--conf", f"spark.executor.memory={config.EXECUTOR_MEMORY}",
        "--conf", f"spark.sql.shuffle.partitions={config.PARTITIONS}",
        "--conf", f"spark.default.parallelism={config.PARTITIONS}",
        "--conf", f"spark.pyspark.python={config.PYSPARK_PYTHON}",
        "--conf", f"spark.pyspark.driver.python={config.PYSPARK_PYTHON}",
        "--conf", f"spark.hadoop.fs.s3a.endpoint=s3.{config.REGION}.amazonaws.com",
        "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider="
                  "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        JOB_SCRIPT,
        "--config", config_uri,
    ]


def alive_workers():
    """Number of ALIVE workers registered at the Spark master (None if the master can't be reached)."""
    try:
        with urllib.request.urlopen(config.SPARK_MASTER_UI.rstrip("/") + "/json/", timeout=5) as r:
            info = json.loads(r.read().decode("utf-8"))
    except Exception:
        return None
    return sum(1 for w in info.get("workers", []) if w.get("state") == "ALIVE")


def check_workers(workers):
    alive = alive_workers()
    if alive is None:
        raise RuntimeError("The Spark master is not reachable. Start the cluster first.")
    if alive < int(workers):
        raise RuntimeError(f"You asked for {workers} workers but only {alive} are running. "
                           "Start more worker instances or choose fewer workers.")
    return alive


def run_spark(job_id, config_uri, workers, log_path):
    """Run spark-submit and wait. Returns (exit_code, last_lines_of_output)."""
    os.makedirs(os.path.dirname(os.path.abspath(log_path)), exist_ok=True)
    env = dict(os.environ)
    env.setdefault("AWS_DEFAULT_REGION", config.REGION)
    env["PYSPARK_PYTHON"] = config.PYSPARK_PYTHON
    tail = deque(maxlen=30)
    with open(log_path, "w", encoding="utf-8") as log:
        proc = subprocess.Popen(build_command(job_id, config_uri, workers), stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, env=env)
        for line in proc.stdout:
            log.write(line)
            tail.append(line.rstrip())
        code = proc.wait()
    return code, "\n".join(tail)


def error_from_tail(tail):
    # the most useful line is usually the last one that mentions an error
    for line in reversed(tail.splitlines()):
        if "Error" in line or "Exception" in line:
            return line.strip()[:500]
    return (tail.strip().splitlines() or ["The job failed."])[-1][:500]


def run_job(job_id):
    """Run a job that was saved as 'queued' and keep its document up to date."""
    import cloud  # imported here so build_command can be used without AWS

    job = cloud.get_job(job_id)
    if job is None:
        raise RuntimeError(f"Job {job_id} not found.")
    job["status"] = "running"
    job["started_at"] = now_iso()
    job["runner_pid"] = os.getpid()
    cloud.save_job(job)

    log_path = os.path.join(config.LOG_DIR, f"{job_id}.log")
    try:
        code, tail = run_spark(job_id, job["config_uri"], job.get("workers", 1), log_path)
    except Exception as e:  # spark-submit missing, etc.
        code, tail = 1, str(e)

    job["ended_at"] = now_iso()
    summary = cloud.read_json(f"results/{job_id}/summary.json")
    if code == 0 and summary is not None:
        job["status"] = "completed"
        job["total_seconds"] = summary.get("total_seconds")
        job["task_seconds"] = {t["task"]: t["seconds"] for t in summary.get("tasks", [])}
    else:
        job["status"] = "failed"
        err = cloud.read_json(f"results/{job_id}/error.json")
        job["error"] = (err or {}).get("error") or error_from_tail(tail)
    try:
        with open(log_path, encoding="utf-8") as f:
            cloud.write_text(f"results/{job_id}/spark.log", f.read())
    except Exception:
        pass
    cloud.save_job(job)
    return job


def start_job_process(job_id):
    """Start runner.py in the background so the web page does not wait for Spark."""
    os.makedirs(config.LOG_DIR, exist_ok=True)
    runner = os.path.join(os.path.dirname(os.path.abspath(__file__)), "runner.py")
    out = open(os.path.join(config.LOG_DIR, f"{job_id}.runner.log"), "w")
    proc = subprocess.Popen([sys.executable, runner, job_id], stdout=out, stderr=subprocess.STDOUT,
                            start_new_session=True, cwd=os.path.dirname(runner))
    return proc.pid
