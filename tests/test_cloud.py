import os
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

import cloud


@pytest.fixture
def saved(monkeypatch):
    docs = []
    monkeypatch.setattr(cloud, "save_job", lambda d: docs.append(dict(d)))
    return docs


def make_job(status="running", pid=None):
    d = {"job_id": "j1", "status": status}
    if pid is not None:
        d["runner_pid"] = pid
    return d


def test_refresh_reads_latest_document(monkeypatch, saved):
    monkeypatch.setattr(cloud, "get_job", lambda j: {"job_id": j, "status": "completed", "total_seconds": 3})
    out = cloud.refresh_job(make_job("queued"))
    assert out["status"] == "completed"
    assert saved == []


def test_refresh_marks_failed_when_runner_died(monkeypatch, saved):
    monkeypatch.setattr(cloud, "get_job", lambda j: make_job("running", pid=999999))
    monkeypatch.setattr(cloud, "_pid_alive", lambda p: False)
    out = cloud.refresh_job(make_job("running"))
    assert out["status"] == "failed"
    assert "runner stopped" in out["error"]
    assert out["ended_at"]
    assert len(saved) == 1


def test_refresh_running_job_with_live_runner(monkeypatch, saved):
    monkeypatch.setattr(cloud, "get_job", lambda j: make_job("running", pid=os.getpid()))
    out = cloud.refresh_job(make_job("queued"))
    assert out["status"] == "running"
    assert saved == []


def test_refresh_finished_job_makes_no_aws_call(monkeypatch, saved):
    def boom(_):
        raise AssertionError("AWS was called")

    monkeypatch.setattr(cloud, "get_job", boom)
    job = make_job("completed")
    assert cloud.refresh_job(job) is job
    assert saved == []


def test_submit_job_starts_runner(monkeypatch):
    import sparkrun
    started = []
    monkeypatch.setattr(sparkrun, "start_job_process", lambda j: started.append(j) or 123)
    assert cloud.submit_job("j1") == 123
    assert started == ["j1"]


def test_floats_are_saved_as_decimal(monkeypatch):
    table = MagicMock()
    db = MagicMock()
    db.Table.return_value = table
    monkeypatch.setattr(cloud, "_dynamodb", lambda: db)
    cloud.save_job({"job_id": "j1", "total_seconds": 1.5, "task_seconds": {"kmeans": 0.25}, "n": [2.0]})
    item = table.put_item.call_args.kwargs["Item"]
    assert item["total_seconds"] == Decimal("1.5")
    assert item["task_seconds"]["kmeans"] == Decimal("0.25")
    assert item["n"] == [Decimal("2.0")]


def test_decimals_become_plain_numbers(monkeypatch):
    table = MagicMock()
    table.get_item.return_value = {"Item": {"dataset_id": "d1", "rows": Decimal("5"), "v": [Decimal("1.5")]}}
    res = MagicMock()
    res.Table.return_value = table
    monkeypatch.setattr(cloud, "_dynamodb", lambda: res)
    d = cloud.get_dataset("d1")
    assert d["rows"] == 5 and isinstance(d["rows"], int)
    assert d["v"] == [1.5]


def test_list_jobs_newest_first_with_pagination(monkeypatch):
    table = MagicMock()
    table.scan.side_effect = [
        {"Items": [{"job_id": "a", "created_at": "2026-01-01"}], "LastEvaluatedKey": {"job_id": "a"}},
        {"Items": [{"job_id": "b", "created_at": "2026-02-01"}]},
    ]
    res = MagicMock()
    res.Table.return_value = table
    monkeypatch.setattr(cloud, "_dynamodb", lambda: res)
    assert [j["job_id"] for j in cloud.list_jobs()] == ["b", "a"]
