import pytest

import config
import sparkrun


def test_build_command_limits_cores_to_the_workers(monkeypatch):
    monkeypatch.setattr(config, "CORES_PER_WORKER", 2)
    monkeypatch.setattr(config, "SPARK_MASTER", "spark://10.0.0.5:7077")
    cmd = sparkrun.build_command("job-1", "s3://b/jobs/job-1/config.json", 4)
    assert cmd[0].endswith("spark-submit")
    assert cmd[cmd.index("--master") + 1] == "spark://10.0.0.5:7077"
    confs = [cmd[i + 1] for i, c in enumerate(cmd) if c == "--conf"]
    assert "spark.executor.cores=2" in confs
    assert "spark.cores.max=8" in confs
    assert cmd[-2:] == ["--config", "s3://b/jobs/job-1/config.json"]
    assert cmd[-3].endswith("job.py")


def test_build_command_rejects_zero_workers():
    with pytest.raises(ValueError):
        sparkrun.build_command("j", "cfg", 0)


def test_check_workers(monkeypatch):
    monkeypatch.setattr(sparkrun, "alive_workers", lambda: None)
    with pytest.raises(RuntimeError, match="not reachable"):
        sparkrun.check_workers(1)
    monkeypatch.setattr(sparkrun, "alive_workers", lambda: 2)
    with pytest.raises(RuntimeError, match="only 2 are running"):
        sparkrun.check_workers(4)
    assert sparkrun.check_workers(2) == 2


def test_error_from_tail():
    tail = "line 1\nPy4JJavaError: something broke\nshutdown hook"
    assert sparkrun.error_from_tail(tail) == "Py4JJavaError: something broke"
    assert sparkrun.error_from_tail("just text") == "just text"


class FakeCloud:
    def __init__(self, job, files):
        self.job = dict(job)
        self.files = files
        self.saved = []
        self.written = {}

    def get_job(self, job_id):
        return dict(self.job)

    def save_job(self, doc):
        self.saved.append(dict(doc))

    def read_json(self, path):
        return self.files.get(path)

    def write_text(self, path, text):
        self.written[path] = text


@pytest.fixture
def fake(monkeypatch, tmp_path):
    import sys
    monkeypatch.setattr(config, "LOG_DIR", str(tmp_path))

    def install(job, files, result):
        fc = FakeCloud(job, files)
        monkeypatch.setitem(sys.modules, "cloud", fc)

        def fake_run(job_id, uri, workers, log_path):
            open(log_path, "w").write("log text\n")
            return result
        monkeypatch.setattr(sparkrun, "run_spark", fake_run)
        return fc
    return install


def test_run_job_completed(fake):
    fc = fake({"job_id": "j1", "status": "queued", "config_uri": "s3://b/c.json", "workers": 2},
              {"results/j1/summary.json": {"total_seconds": 12.5,
                                           "tasks": [{"task": "kmeans", "status": "ok", "seconds": 4.0}]}},
              (0, "ok"))
    job = sparkrun.run_job("j1")
    assert [d["status"] for d in fc.saved] == ["running", "completed"]
    assert job["total_seconds"] == 12.5 and job["task_seconds"] == {"kmeans": 4.0}
    assert job["started_at"] and job["ended_at"]
    assert fc.written["results/j1/spark.log"] == "log text\n"


def test_run_job_failed_uses_error_json(fake):
    fc = fake({"job_id": "j1", "status": "queued", "config_uri": "u", "workers": 1},
              {"results/j1/error.json": {"error": "bad column"}}, (1, "Exception: x"))
    job = sparkrun.run_job("j1")
    assert job["status"] == "failed" and job["error"] == "bad column"
    assert fc.saved[-1]["status"] == "failed"


def test_run_job_failed_uses_log_tail(fake):
    fake({"job_id": "j1", "status": "queued", "config_uri": "u", "workers": 1}, {}, (1, "a\nRuntimeError: boom\nb"))
    assert sparkrun.run_job("j1")["error"] == "RuntimeError: boom"
