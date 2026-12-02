import os

from job import clean_name, read_dataset, numeric_columns, profile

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
