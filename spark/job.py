import re
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

NUMERIC_TYPES = (
    T.ByteType, T.ShortType, T.IntegerType, T.LongType,
    T.FloatType, T.DoubleType, T.DecimalType,
)


def clean_name(name):
    n = re.sub(r"[^A-Za-z0-9_]", "_", name.strip())
    if n == "":
        return "col"
    if n[0].isdigit():
        n = "c_" + n
    return n


def read_dataset(spark, path, fmt, json_multiline=False):
    if fmt == "csv":
        df = spark.read.csv(path, header=True, inferSchema=True)
    elif fmt == "json":
        df = spark.read.option("multiLine", json_multiline).json(path)
    else:
        df = spark.read.parquet(path)

    # hena bnsaf asami el columns w n7el el tekrar
    seen = set()
    new_names = []
    for c in df.columns:
        n = clean_name(c)
        base = n
        i = 2
        while n in seen:
            n = f"{base}_{i}"
            i += 1
        seen.add(n)
        new_names.append(n)
    return df.toDF(*new_names)


def numeric_columns(df):
    return [f.name for f in df.schema.fields if isinstance(f.dataType, NUMERIC_TYPES)]


def to_num(v):
    if v is None:
        return None
    return float(v)


def profile(df, size_bytes):
    rows = df.count()
    nums = numeric_columns(df)

    # kol el arkam fe agg wa7da bas
    exprs = []
    for i, c in enumerate(df.columns):
        col = F.col(f"`{c}`")
        exprs.append(F.count(F.when(col.isNull(), 1)).alias(f"m{i}"))
        exprs.append(F.approx_count_distinct(col).alias(f"d{i}"))
        if c in nums:
            exprs.append(F.min(col).alias(f"mn{i}"))
            exprs.append(F.max(col).alias(f"mx{i}"))
            exprs.append(F.avg(col).alias(f"av{i}"))
    r = df.agg(*exprs).first().asDict()

    info = []
    for i, f in enumerate(df.schema.fields):
        missing = int(r[f"m{i}"])
        pct = round(missing / rows * 100, 2) if rows > 0 else 0.0
        is_num = f.name in nums
        info.append({
            "name": f.name,
            "type": f.dataType.simpleString(),
            "missing": missing,
            "missing_pct": pct,
            "distinct": int(r[f"d{i}"]),
            "min": to_num(r[f"mn{i}"]) if is_num else None,
            "max": to_num(r[f"mx{i}"]) if is_num else None,
            "mean": to_num(r[f"av{i}"]) if is_num else None,
        })

    return {
        "rows": rows,
        "columns": len(df.columns),
        "size_bytes": size_bytes,
        "column_info": info,
    }


INT_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)


def prepare(df, prep):
    rows_before = df.count()
    if prep.get("drop_duplicates"):
        df = df.dropDuplicates()
    after_dups = df.count()

    mode = prep.get("missing", "none")
    dropped = 0
    filled = []
    if mode == "drop":
        df = df.na.drop()
        dropped = after_dups - df.count()
    elif mode == "fill":
        nums = numeric_columns(df)

        # null count w el mean fe agg wa7da
        exprs = []
        for i, c in enumerate(df.columns):
            col = F.col(f"`{c}`")
            exprs.append(F.count(F.when(col.isNull(), 1)).alias(f"m{i}"))
            if c in nums:
                exprs.append(F.avg(col).alias(f"av{i}"))
        r = df.agg(*exprs).first().asDict()

        values = {}
        for i, f in enumerate(df.schema.fields):
            if int(r[f"m{i}"]) == 0:
                continue
            if f.name in nums:
                mean = r[f"av{i}"]
                if mean is None:
                    continue
                if isinstance(f.dataType, INT_TYPES):
                    values[f.name] = int(round(mean))
                else:
                    values[f.name] = float(mean)
            elif isinstance(f.dataType, T.StringType):
                values[f.name] = "unknown"
        if values:
            df = df.na.fill(values)
        filled = list(values.keys())

    return df, {
        "rows_before": rows_before,
        "rows_after": df.count(),
        "duplicates_removed": rows_before - after_dups,
        "missing_mode": mode,
        "rows_dropped_missing": dropped,
        "filled_columns": filled,
    }
