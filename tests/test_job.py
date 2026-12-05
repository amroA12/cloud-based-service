import os

from job import clean_name, read_dataset, numeric_columns, profile, prepare, run_supervised, run_kmeans, run_correlation, run_time_agg, run

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(ROOT, "sample_data", "small_trips.csv")


def test_spark_works(trips_df):
    # lw el spark sha8al el count lazem yeb2a 30
    assert trips_df.count() == 30


def test_read_renames_bad_columns(spark):
    df = read_dataset(spark, CSV, "csv")
    assert "Trip_Zone" in df.columns


def test_read_json_multiline(spark, tmp_path):
    # file json array mesh json lines
    p = tmp_path / "a.json"
    p.write_text('[{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]')
    df = read_dataset(spark, str(p), "json", json_multiline=True)
    assert df.count() == 2 and set(df.columns) == {"a", "b"}


def test_profile_measures(spark):
    df = read_dataset(spark, CSV, "csv")
    p = profile(df, 1234)
    assert p["rows"] == 30 and p["columns"] == 7 and p["size_bytes"] == 1234
    pc = next(c for c in p["column_info"] if c["name"] == "passenger_count")
    assert pc["missing"] == 2 and pc["missing_pct"] == round(2 / 30 * 100, 2)
    assert pc["min"] is not None and pc["mean"] is not None
    pt = next(c for c in p["column_info"] if c["name"] == "payment_type")
    assert pt["distinct"] == 2 and pt["mean"] is None


def test_prepare_drop_duplicates(trips_df):
    out, rep = prepare(trips_df, {"drop_duplicates": True, "missing": "none"})
    assert rep["duplicates_removed"] == 2 and out.count() == 28


def test_prepare_fill_missing(trips_df):
    out, rep = prepare(trips_df, {"drop_duplicates": False, "missing": "fill"})
    assert out.filter("passenger_count is null or tip_amount is null").count() == 0
    assert "passenger_count" in rep["filled_columns"] and out.count() == 30


def test_prepare_drop_missing(trips_df):
    out, rep = prepare(trips_df, {"drop_duplicates": False, "missing": "drop"})
    assert rep["rows_dropped_missing"] == 3 and out.count() == 27


def test_supervised_regression(trips_df):
    res, preds = run_supervised(trips_df, "fare_amount", ["trip_distance"])
    assert res["status"] == "ok" and res["kind"] == "regression"
    assert set(res["metrics"]) == {"rmse", "mae", "r2"}
    assert "prediction" in preds.columns


def test_supervised_classification(trips_df):
    res, _ = run_supervised(trips_df, "payment_type", ["trip_distance", "fare_amount"])
    assert res["kind"] == "classification" and 0 <= res["metrics"]["accuracy"] <= 1


def test_supervised_skips_bad_target(trips_df):
    from pyspark.sql.functions import lit
    res, preds = run_supervised(trips_df.withColumn("k", lit(1)), "k", ["trip_distance"])
    assert res["status"] == "skipped" and "distinct" in res["reason"] and preds is None


def test_kmeans(trips_df):
    res, sample = run_kmeans(trips_df, ["trip_distance", "fare_amount"], 3)
    assert res["status"] == "ok" and len(res["centers"]) == 3
    assert sum(res["cluster_sizes"].values()) == trips_df.na.drop(subset=["trip_distance", "fare_amount"]).count()


def test_kmeans_skips_string_only(trips_df):
    res, sample = run_kmeans(trips_df, ["payment_type"], 3)
    assert res["status"] == "skipped" and sample is None


def test_correlation(trips_df):
    res = run_correlation(trips_df, ["trip_distance", "fare_amount", "tip_amount"])
    assert len(res["matrix"]) == 3 and abs(res["matrix"][0][0] - 1.0) < 1e-9


def test_correlation_needs_two(trips_df):
    assert run_correlation(trips_df, ["fare_amount"])["status"] == "skipped"


def test_time_agg_string_timestamp(trips_df):
    res, out = run_time_agg(trips_df, "pickup_time", "fare_amount", "day", None)
    assert res["mode"] == "time" and len(res["rows"]) == 3


def test_time_agg_fallback(trips_df):
    res, _ = run_time_agg(trips_df, "payment_type", "fare_amount", "day", "payment_type")
    assert res["mode"] == "group" and res["note"] and len(res["rows"]) == 2


def test_run_pipeline_local(spark, tmp_path):
    # el run kolo locally 3ashan ne2kked en el files kolaha bttktb
    cfg = {"job_id": "t1", "input_path": CSV, "format": "csv",
           "json_multiline": False, "size_bytes": 100, "output_prefix": str(tmp_path / "out"),
           "prep": {"drop_duplicates": True, "missing": "fill"},
           "tasks": {"kmeans": {"k": 2, "features": ["trip_distance", "fare_amount"]},
                     "correlation": {"columns": ["trip_distance", "fare_amount"]}}}
    summary = run(cfg, spark, write_prepared=False)
    assert [t["status"] for t in summary["tasks"]] == ["ok", "ok"]
    assert (tmp_path / "out" / "profile_after.json").exists()
    assert (tmp_path / "out" / "summary.json").exists()
    assert all("seconds" in t for t in summary["tasks"])


def test_run_writes_error_json(spark, tmp_path):
    import pytest
    cfg = {"job_id": "t2", "input_path": str(tmp_path / "missing.csv"), "format": "csv",
           "json_multiline": False, "size_bytes": 1, "output_prefix": str(tmp_path / "out"),
           "prep": {"drop_duplicates": False, "missing": "none"}, "tasks": {}}
    with pytest.raises(Exception):
        run(cfg, spark, write_prepared=False)
    assert (tmp_path / "out" / "error.json").exists()


def make_df(spark, rows, schema):
    return spark.createDataFrame(rows, schema)


def empty_col_df(spark):
    from pyspark.sql import types as T
    schema = T.StructType([
        T.StructField("a", T.DoubleType()), T.StructField("b", T.DoubleType()),
        T.StructField("e", T.DoubleType()), T.StructField("t", T.DoubleType()),
    ])
    rows = [(float(i), float(i * 2 + (i % 3)), None, float(i % 4)) for i in range(20)]
    return make_df(spark, rows, schema)


def test_time_agg_timestamp_ntz(spark, tmp_path):
    import pandas as pd
    p = tmp_path / "ntz.parquet"
    pdf = pd.DataFrame({"t": pd.to_datetime(["2024-01-01 10:00", "2024-01-02 11:00"]), "v": [1.0, 2.0]})
    # spark mesh bytfham nanos, fa bnrg3ha micro
    pdf.to_parquet(p, coerce_timestamps="us", allow_truncated_timestamps=True)
    df = read_dataset(spark, str(p), "parquet")
    assert df.schema["t"].dataType.simpleString() == "timestamp_ntz"
    res, _ = run_time_agg(df, "t", "v", "day", None)
    assert res["mode"] == "time"


def test_prepare_drop_ignores_empty_column(spark):
    df = empty_col_df(spark)
    out, rep = prepare(df, {"missing": "drop"})
    assert out.count() == 20 and rep["empty_columns"] == ["e"]


def test_prepare_fill_reports_empty_and_none(spark, trips_df):
    _, rep = prepare(empty_col_df(spark), {"missing": "fill"})
    assert rep["empty_columns"] == ["e"]
    _, rep2 = prepare(trips_df, {"missing": "none"})
    assert rep2["empty_columns"] == []


def test_run_skips_all_when_no_rows(spark, tmp_path):
    import json
    p = tmp_path / "d.csv"
    p.write_text("a,b,c\n1,,3\n,2,3\n1,2,\n")
    cfg = {"job_id": "t3", "input_path": str(p), "format": "csv",
           "json_multiline": False, "size_bytes": 1, "output_prefix": str(tmp_path / "out"),
           "prep": {"drop_duplicates": False, "missing": "drop"},
           "tasks": {"kmeans": {"k": 2, "features": ["a", "b"]},
                     "correlation": {"columns": ["a", "b"]}}}
    summary = run(cfg, spark, write_prepared=False)
    reason = "The dataset has no rows left after data preparation."
    assert [t["status"] for t in summary["tasks"]] == ["skipped", "skipped"]
    assert all(t["reason"] == reason and "seconds" in t for t in summary["tasks"])
    saved = json.loads((tmp_path / "out" / "kmeans.json").read_text())
    assert saved["status"] == "skipped" and saved["reason"] == reason


def test_supervised_empty_feature(spark):
    res, _ = run_supervised(empty_col_df(spark), "t", ["a", "e"])
    assert res["status"] == "ok" and res["features"] == ["a"] and res["ignored_features"] == ["e"]


def test_supervised_only_empty_features(spark):
    res, _ = run_supervised(empty_col_df(spark), "t", ["e"])
    assert res["status"] == "skipped" and "numeric features" in res["reason"]


def test_supervised_empty_target(spark):
    res, _ = run_supervised(empty_col_df(spark), "e", ["a"])
    assert res["status"] == "skipped" and res["reason"] == "Target 'e' has no values."


def test_supervised_too_few_rows(spark):
    from pyspark.sql import types as T
    schema = T.StructType([T.StructField("a", T.DoubleType()), T.StructField("y", T.DoubleType())])
    df = make_df(spark, [(1.0, 1.0), (None, 2.0), (3.0, None)], schema)
    res, _ = run_supervised(df, "y", ["a"])
    assert res["status"] == "skipped" and res["reason"].endswith(".")


def test_supervised_constant_string_target(spark):
    from pyspark.sql import types as T
    schema = T.StructType([T.StructField("a", T.DoubleType()), T.StructField("s", T.StringType())])
    df = make_df(spark, [(float(i), "x") for i in range(5)], schema)
    res, _ = run_supervised(df, "s", ["a"])
    assert res["status"] == "skipped" and "only one distinct value" in res["reason"]


def test_supervised_string_too_many(spark):
    from pyspark.sql import types as T
    schema = T.StructType([T.StructField("a", T.DoubleType()), T.StructField("s", T.StringType())])
    df = make_df(spark, [(float(i), f"v{i}") for i in range(30)], schema)
    res, _ = run_supervised(df, "s", ["a"])
    assert "too many distinct values" in res["reason"]


def test_kmeans_empty_feature(spark):
    res, _ = run_kmeans(empty_col_df(spark), ["a", "b", "e"], 2)
    assert res["status"] == "ok" and res["features"] == ["a", "b"] and res["ignored_features"] == ["e"]
    res2, _ = run_kmeans(empty_col_df(spark), ["e"], 2)
    assert res2["status"] == "skipped" and res2["reason"] == "There are no numeric features to cluster on."


def test_correlation_empty_column(spark):
    res = run_correlation(empty_col_df(spark), ["a", "b", "e"])
    assert res["status"] == "ok" and res["columns"] == ["a", "b"] and res["ignored_columns"] == ["e"]
    res2 = run_correlation(empty_col_df(spark), ["a", "e"])
    assert res2["status"] == "skipped"


def test_arabic_column_names(spark, tmp_path):
    assert clean_name("الاسم") == "الاسم"
    p = tmp_path / "ar.csv"
    p.write_text("الاسم,السعر,الكمية\nأ,1.5,3\nب,2.5,5\nج,3.5,4\nد,4.0,9\n", encoding="utf-8")
    df = read_dataset(spark, str(p), "csv")
    assert df.columns == ["الاسم", "السعر", "الكمية"]
    pr = profile(df, 1)
    assert [c["name"] for c in pr["column_info"]][1] == "السعر"
    res = run_correlation(df, ["السعر", "الكمية"])
    assert res["status"] == "ok" and res["columns"] == ["السعر", "الكمية"]
    res2, _ = run_kmeans(df, ["السعر", "الكمية"], 2)
    assert res2["status"] == "ok"
