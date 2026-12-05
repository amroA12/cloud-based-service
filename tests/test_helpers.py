import os

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import helpers

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(ROOT, "sample_data", "small_trips.csv")


def test_clean_name_matches_app():
    import job
    for n in ["Trip Zone", "a.b", "1st", " x ", "ok_name", "%", "الاسم", "السعر ($)", "١٢"]:
        assert helpers.clean_name(n) == job.clean_name(n)


def test_inspect_json_array_and_lines():
    a = helpers.inspect_upload("a.json", b'[{"x": 1}, {"x": 2}]')
    l = helpers.inspect_upload("l.json", b'{"x": 1}\n{"x": 2}\n')
    assert a["ok"] and a["json_multiline"] is True
    assert l["ok"] and l["json_multiline"] is False and l["columns"] == ["x"]


def test_inspect_rejects_bad_files():
    assert not helpers.inspect_upload("a.txt", b"hello")["ok"]
    assert not helpers.inspect_upload("a.csv", b"")["ok"]
    assert not helpers.inspect_upload("a.parquet", b"not parquet")["ok"]


def test_inspect_csv():
    with open(CSV, "rb") as f:
        r = helpers.inspect_upload("small_trips.CSV", f.read())
    assert r["ok"] and r["format"] == "csv"
    assert "Trip_Zone" in r["columns"]
    assert "fare_amount" in r["numeric_columns"] and "payment_type" not in r["numeric_columns"]
    assert len(r["preview"]) == 5 and "Trip_Zone" in r["preview"].columns
    assert r["num_rows"] is None and r["json_multiline"] is False


def test_inspect_parquet(tmp_path):
    p = tmp_path / "a.parquet"
    pq.write_table(pa.table({"x y": [1, 2, 3], "name": ["a", "b", "c"]}), p)
    r = helpers.inspect_upload("a.parquet", p.read_bytes())
    assert r["ok"] and r["format"] == "parquet"
    assert r["num_rows"] == 3
    assert r["columns"] == ["x_y", "name"] and r["numeric_columns"] == ["x_y"]


def test_inspect_clashing_names():
    r = helpers.inspect_upload("a.csv", b"a b,a.b\n1,2\n3,4\n")
    assert r["columns"] == ["a_b", "a_b_2"]
    assert list(r["preview"].columns) == ["a_b", "a_b_2"]


def test_inspect_big_json_array_rejected(monkeypatch):
    monkeypatch.setattr(helpers, "MAX_JSON_ARRAY", 10)
    r = helpers.inspect_upload("a.json", b'[{"x": 1}, {"x": 2}, {"x": 3}]')
    assert not r["ok"] and "JSON Lines" in r["error"]


def test_inspect_json_array_must_be_objects():
    assert not helpers.inspect_upload("a.json", b"[1, 2, 3]")["ok"]


def test_inspect_header_only_csv_does_not_crash():
    assert not helpers.inspect_upload("a.csv", b"a,b\n")["ok"]


def test_map_state():
    assert helpers.map_state("PENDING") == "queued"
    assert helpers.map_state("COMPLETED") == "completed"
    assert helpers.map_state("FAILED") == "failed"
    assert helpers.map_state("INTERRUPTED") == "failed"


def test_map_state_more():
    assert helpers.map_state("RUNNING") == "running"
    assert helpers.map_state("CANCEL_PENDING") == "running"
    assert helpers.map_state("CANCELLED") == "failed"
    assert helpers.map_state("WHATEVER") == "queued"


def test_extract_times():
    from datetime import datetime as D
    t1, t2, t3 = D(2026, 1, 1, 10), D(2026, 1, 1, 10, 1), D(2026, 1, 1, 10, 5)
    done = {"Status": {"State": "COMPLETED",
                       "Timeline": {"CreationDateTime": t1, "StartDateTime": t2, "EndDateTime": t3}}}
    assert helpers.extract_times(done) == (t2, t3)
    waiting = {"Status": {"State": "PENDING", "Timeline": {"CreationDateTime": t1}}}
    assert helpers.extract_times(waiting) == (None, None)


DS = {"s3_path": "s3://b/x.csv", "format": "csv", "json_multiline": False, "size_bytes": 1}
PREP = {"drop_duplicates": False, "missing": "none"}


def test_build_config_needs_a_task():
    with pytest.raises(ValueError):
        helpers.build_job_config("job-1", {"s3_path": "s3://b/x.csv", "format": "csv",
            "json_multiline": False, "size_bytes": 1}, "b", {"drop_duplicates": False, "missing": "none"}, {})


def test_build_config_shape():
    tasks = {"correlation": {"columns": ["a", "b"]}}
    c = helpers.build_job_config("job-1", DS, "bk", PREP, tasks)
    assert list(c.keys()) == ["job_id", "input_path", "format", "json_multiline",
                              "size_bytes", "output_prefix", "prep", "tasks"]
    assert c["input_path"] == "s3://b/x.csv"
    assert c["output_prefix"] == "s3://bk/results/job-1"
    assert c["prep"] == PREP and c["tasks"] == tasks


def test_build_config_missing_columns():
    bad = [
        {"supervised": {"features": ["a"]}},
        {"supervised": {"target": "t", "features": []}},
        {"kmeans": {"features": []}},
        {"correlation": {"columns": []}},
        {"time_agg": {}},
    ]
    for tasks in bad:
        with pytest.raises(ValueError):
            helpers.build_job_config("job-1", DS, "bk", PREP, tasks)


def test_new_id():
    i = helpers.new_id("job")
    assert i.startswith("job-") and len(i) == len("job-") + 8
    assert helpers.new_id("job") != i


def test_inspect_csv_repeated_header():
    # nafs asami el spark: a, a_2, a_3
    r = helpers.inspect_upload("d.csv", b"a,a_2,a\n1,2,3\n")
    assert r["ok"] and r["columns"] == ["a", "a_2", "a_3"]


def test_inspect_empty_column_not_numeric():
    r = helpers.inspect_upload("a.csv", b"a,b,c\n1,,x\n2,,y\n")
    assert r["numeric_columns"] == ["a"]


def test_inspect_arabic_names():
    r = helpers.inspect_upload("a.csv", "الاسم,السعر\nأ,1\nب,2\n".encode("utf-8"))
    assert r["columns"] == ["الاسم", "السعر"] and r["numeric_columns"] == ["السعر"]
    assert "السعر" in r["preview"].columns
