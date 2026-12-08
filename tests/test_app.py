import json
import os

import pytest
from streamlit.testing.v1 import AppTest

import cloud
import config
import sparkrun

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app.py")

TASKS = {
    "supervised": {"target": "fare", "features": ["dist"]},
    "kmeans": {"k": 2, "features": ["dist", "fare"]},
    "correlation": {"columns": ["dist", "fare"]},
    "time_agg": {"time_col": "t", "value_col": "fare", "granularity": "day", "group_col": "pay"},
}

FILES = {
    "summary.json": {
        "tasks": [{"task": "supervised", "status": "ok", "seconds": 1.0},
                  {"task": "kmeans", "status": "skipped", "seconds": 0.1, "reason": "no numeric features"},
                  {"task": "correlation", "status": "ok", "seconds": 1.0},
                  {"task": "time_agg", "status": "ok", "seconds": 1.0}],
        "prep": {"rows_before": 10, "rows_after": 9, "duplicates_removed": 1,
                 "missing_mode": "fill", "rows_dropped_missing": 0, "filled_columns": ["fare"]},
    },
    "profile_before.json": {"rows": 10, "columns": 2, "size_bytes": 100,
                            "column_info": [{"name": "dist", "type": "double", "missing": 0}]},
    "profile_after.json": {"rows": 9, "columns": 2, "size_bytes": 90,
                           "column_info": [{"name": "dist", "type": "double", "missing": 0}]},
    "supervised.json": {"task": "supervised", "status": "ok", "kind": "regression", "model": "LinearRegression",
                        "target": "fare", "train_rows": 7, "test_rows": 2,
                        "metrics": {"rmse": 1.0, "mae": 0.5, "r2": None},
                        "coefficients": {"dist": 2.5}},
    "kmeans.json": {"task": "kmeans", "status": "skipped", "reason": "no numeric features"},
    "correlation.json": {"task": "correlation", "status": "ok", "columns": ["dist", "fare"],
                         "matrix": [[1.0, None], [None, 1.0]], "top_pairs": []},
    "time_agg.json": {"task": "time_agg", "status": "ok", "mode": "time", "note": None,
                      "rows": [{"period": "2024-01-01 00:00:00", "count": 3, "avg_value": 1.0, "sum_value": 3.0}]},
}


@pytest.fixture
def fake_cloud(monkeypatch):
    monkeypatch.setattr(config, "BUCKET", "test-bucket")
    monkeypatch.setattr(cloud, "list_datasets", lambda: [])
    monkeypatch.setattr(cloud, "list_jobs", lambda: [])
    monkeypatch.setattr(cloud, "refresh_job", lambda j: j)
    monkeypatch.setattr(cloud, "read_json", lambda p: None)
    monkeypatch.setattr(cloud, "read_bytes", lambda p: b"a,b\n1,2\n")
    monkeypatch.setattr(cloud, "list_outputs", lambda j: [])
    monkeypatch.setattr(cloud, "list_benchmarks", lambda: [])
    monkeypatch.setattr(sparkrun, "alive_workers", lambda: 8)


PAGE_KEYS = {"Home": "home", "Upload dataset": "upload", "New job": "new_job", "Jobs": "jobs",
             "Results": "results", "Performance": "performance"}


def run_page(page, lang="en"):
    at = AppTest.from_file(APP, default_timeout=30)
    at.session_state["lang"] = lang
    at.session_state["page"] = PAGE_KEYS[page]
    at.run()
    return at


@pytest.mark.parametrize("page", list(PAGE_KEYS))
@pytest.mark.parametrize("lang", ["en", "ar"])
def test_pages_empty_state(fake_cloud, page, lang):
    at = run_page(page, lang)
    assert not at.exception
    if page == "Performance" and lang == "en":
        assert any("No benchmarks yet" in i.value for i in at.info)
    elif page not in ("Upload dataset", "Home", "Performance"):
        assert len(at.info) == 1


def test_every_text_has_both_languages():
    from i18n import TEXT
    for key, pair in TEXT.items():
        assert len(pair) == 2 and all(pair), key


def test_results_with_fake_job(fake_cloud, monkeypatch):
    job = {"job_id": "job-1", "dataset_name": "t.csv", "status": "completed", "config": json.dumps({"tasks": TASKS})}
    monkeypatch.setattr(cloud, "list_jobs", lambda: [job])
    monkeypatch.setattr(cloud, "read_json", lambda p: FILES.get(p.split("/")[-1]))
    monkeypatch.setattr(cloud, "list_outputs", lambda j: [("summary.json", 10), ("kmeans.json", 5)])
    at = run_page("Results")
    assert not at.exception
    headers = [h.value for h in at.subheader]
    assert any("Supervised learning" in h for h in headers) and any("Time aggregation" in h for h in headers)
    # el task el skipped talaa warning
    assert any("no numeric features" in w.value for w in at.warning)


def results_with_prep(monkeypatch, prep):
    files = dict(FILES)
    files["summary.json"] = dict(FILES["summary.json"], prep=prep)
    job = {"job_id": "job-1", "dataset_name": "t.csv", "status": "completed", "config": json.dumps({"tasks": TASKS})}
    monkeypatch.setattr(cloud, "list_jobs", lambda: [job])
    monkeypatch.setattr(cloud, "read_json", lambda p: files.get(p.split("/")[-1]))
    return run_page("Results")


def test_results_no_rows_error(fake_cloud, monkeypatch):
    prep = dict(FILES["summary.json"]["prep"], rows_after=0, empty_columns=[])
    at = results_with_prep(monkeypatch, prep)
    assert not at.exception
    assert any("All rows were removed during data preparation" in e.value for e in at.error)


def test_results_empty_columns_info(fake_cloud, monkeypatch):
    prep = dict(FILES["summary.json"]["prep"], empty_columns=["x1", "x2"])
    at = results_with_prep(monkeypatch, prep)
    assert not at.exception
    assert any("x1" in i.value and "x2" in i.value for i in at.info)
    assert not at.error


def test_performance_shows_results(fake_cloud, monkeypatch):
    bench = {"benchmark_id": "bench-1", "dataset_name": "t.csv", "status": "completed", "done": 12,
             "total": 12, "partitions": 64, "cores_per_worker": 2, "tasks": ["kmeans"], "base_job": "job-1"}
    rows = [{"workers": 1, "seconds": 100.0, "speedup": 1.0, "efficiency": 1.0},
            {"workers": 2, "seconds": 55.0, "speedup": 1.82, "efficiency": 0.91}]
    monkeypatch.setattr(cloud, "list_benchmarks", lambda: [bench])
    monkeypatch.setattr(cloud, "read_json", lambda p: {"kmeans": rows, "total": rows} if p.endswith("results.json") else None)
    at = run_page("Performance")
    assert not at.exception
    headers = [h.value for h in at.subheader]
    assert any("K-Means clustering" in h for h in headers) and "Whole job" in headers
    assert len(at.dataframe) == 2


def test_results_in_arabic(fake_cloud, monkeypatch):
    job = {"job_id": "job-1", "dataset_name": "t.csv", "status": "completed", "config": json.dumps({"tasks": TASKS})}
    monkeypatch.setattr(cloud, "list_jobs", lambda: [job])
    monkeypatch.setattr(cloud, "read_json", lambda p: FILES.get(p.split("/")[-1]))
    at = run_page("Results", "ar")
    assert not at.exception
    assert any("تقرير تجهيز البيانات" in h.value for h in at.subheader)

