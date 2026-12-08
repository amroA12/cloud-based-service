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


def test_speedup_table():
    rows = helpers.speedup_table({1: 100.0, 2: 50.0, 4: 40.0, 8: 25.0})
    assert [r["workers"] for r in rows] == [1, 2, 4, 8]
    assert rows[0]["speedup"] == 1.0 and rows[0]["efficiency"] == 1.0
    assert rows[1]["speedup"] == 2.0 and rows[1]["efficiency"] == 1.0
    assert rows[2]["speedup"] == 2.5 and rows[2]["efficiency"] == 0.62
    assert rows[3]["speedup"] == 4.0 and rows[3]["efficiency"] == 0.5


def test_speedup_table_needs_baseline():
    with pytest.raises(ValueError):
        helpers.speedup_table({2: 10.0})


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
                              "size_bytes", "output_prefix", "prep", "tasks", "workers", "partitions"]
    assert c["workers"] == 1 and c["partitions"] == 0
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
