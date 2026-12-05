from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

import cloud


@pytest.fixture
def saved(monkeypatch):
    docs = []
    monkeypatch.setattr(cloud, "save_job", lambda d: docs.append(dict(d)))
    return docs


def make_job(status="running"):
    return {"job_id": "j1", "status": status, "cluster_id": "c1", "emr_step_id": "s1"}


def step_resp(state, timeline=None, details=None):
    status = {"State": state, "Timeline": timeline or {}}
    if details:
        status["FailureDetails"] = details
    return {"Step": {"Status": status}}


def fake_emr(monkeypatch, resp=None, exc=None):
    emr = MagicMock()
    if exc:
        emr.describe_step.side_effect = exc
    else:
        emr.describe_step.return_value = resp
    monkeypatch.setattr(cloud, "_emr", lambda: emr)
    return emr


def test_submit_job_step(monkeypatch):
    monkeypatch.setattr(cloud.config, "BUCKET", "bkt")
    monkeypatch.setattr(cloud, "find_cluster", lambda: "c1")
    emr = MagicMock()
    emr.add_job_flow_steps.return_value = {"StepIds": ["s-9"]}
    monkeypatch.setattr(cloud, "_emr", lambda: emr)
    assert cloud.submit_job("j1", "s3://bkt/cfg.json") == ("c1", "s-9")
    kw = emr.add_job_flow_steps.call_args.kwargs
    step = kw["Steps"][0]
    assert kw["JobFlowId"] == "c1"
    assert step["Name"] == "j1"
    assert step["ActionOnFailure"] == "CONTINUE"
    assert step["HadoopJarStep"]["Jar"] == "command-runner.jar"
    assert step["HadoopJarStep"]["Args"] == [
        "spark-submit", "--deploy-mode", "client", "s3://bkt/code/job.py", "--config", "s3://bkt/cfg.json",
    ]


def test_refresh_running(monkeypatch, saved):
    fake_emr(monkeypatch, step_resp("RUNNING"))
    out = cloud.refresh_job(make_job("queued"))
    assert out["status"] == "running"
    assert len(saved) == 1


def test_refresh_completed_times_are_iso(monkeypatch, saved):
    t1 = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 1, 1, 10, 5, tzinfo=timezone.utc)
    fake_emr(monkeypatch, step_resp("COMPLETED", {"StartDateTime": t1, "EndDateTime": t2}))
    out = cloud.refresh_job(make_job())
    assert out["status"] == "completed"
    assert out["started_at"] == t1.isoformat()
    assert out["ended_at"] == t2.isoformat()


def test_refresh_failed_uses_error_json(monkeypatch, saved):
    fake_emr(monkeypatch, step_resp("FAILED", details={"Message": "emr msg"}))
    monkeypatch.setattr(cloud, "read_json", lambda p: {"error": "bad column"})
    out = cloud.refresh_job(make_job())
    assert out["status"] == "failed"
    assert out["error"] == "bad column"


def test_refresh_failed_falls_back_to_failure_details(monkeypatch, saved):
    fake_emr(monkeypatch, step_resp("FAILED", details={"Message": "emr msg"}))
    monkeypatch.setattr(cloud, "read_json", lambda p: None)
    assert cloud.refresh_job(make_job())["error"] == "emr msg"


def test_refresh_client_error_marks_failed(monkeypatch, saved):
    err = ClientError({"Error": {"Code": "InvalidRequestException", "Message": "no such step"}}, "DescribeStep")
    fake_emr(monkeypatch, exc=err)
    out = cloud.refresh_job(make_job())
    assert out["status"] == "failed"
    assert out["error"] == "no such step"
    assert out["ended_at"]
    assert len(saved) == 1


def test_refresh_finished_job_makes_no_aws_call(monkeypatch, saved):
    def boom():
        raise AssertionError("AWS was called")

    monkeypatch.setattr(cloud, "_emr", boom)
    job = make_job("completed")
    assert cloud.refresh_job(job) is job
    assert saved == []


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
