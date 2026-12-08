import argparse
import json
import math
import os
import re
import sys
import time
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import IndexToString, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

NUMERIC_TYPES = (
    T.ByteType, T.ShortType, T.IntegerType, T.LongType,
    T.FloatType, T.DoubleType, T.DecimalType,
)


def clean_name(name):
    n = re.sub(r"[^\w]", "_", name.strip())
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


def non_null_counts(df, cols):
    # 3dd el qiyam el mesh null le kol column fe agg wa7da
    if not cols:
        return {}
    r = df.agg(*[F.count(F.col(f"`{c}`")).alias(f"n{i}") for i, c in enumerate(cols)]).first()
    return {c: int(r[f"n{i}"]) for i, c in enumerate(cols)}


def prepare(df, prep):
    rows_before = df.count()
    if prep.get("drop_duplicates"):
        df = df.dropDuplicates()
    after_dups = df.count()

    mode = prep.get("missing", "none")
    dropped = 0
    filled = []
    empty = []
    if mode in ("drop", "fill"):
        counts = non_null_counts(df, df.columns)
        empty = [c for c in df.columns if counts[c] == 0]
    if mode == "drop":
        # el a3mda el fadya mnsheeluhash 3shan mayms7ush kol el rows
        keep = [c for c in df.columns if c not in empty]
        df = df.na.drop(subset=keep) if keep else df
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
        "empty_columns": empty,
    }


def clean_float(v):
    if v is None:
        return None
    v = float(v)
    if math.isnan(v) or math.isinf(v):
        return None
    return v


def supervised_kind(df, target):
    distinct = df.agg(F.approx_count_distinct(F.col(f"`{target}`"))).first()[0]
    if distinct < 2:
        return "none"
    if target in numeric_columns(df) and distinct > 10:
        return "regression"
    if distinct <= 10:
        return "classification"
    return "none"


def skip_supervised(reason, target):
    return {"task": "supervised", "status": "skipped", "target": target, "reason": reason}, None


def run_supervised(df, target, features):
    start = time.time()
    if target not in df.columns:
        return skip_supervised(f"Target '{target}' is not a column in the dataset.", target)
    if target in features:
        return skip_supervised(f"Target '{target}' cannot also be one of the features.", target)

    nums = numeric_columns(df)
    cand = [c for c in features if c in nums and c in df.columns]
    counts = non_null_counts(df, list(dict.fromkeys(cand + [target])))
    if counts[target] == 0:
        return skip_supervised(f"Target '{target}' has no values.", target)
    used = [c for c in cand if counts[c] > 0]
    ignored = [c for c in features if c not in used]
    if not used:
        return skip_supervised("There are no numeric features to train a model on.", target)

    kind = supervised_kind(df, target)
    if kind == "none":
        distinct = df.agg(F.approx_count_distinct(F.col(f"`{target}`"))).first()[0]
        if distinct == 0:
            reason = f"Target '{target}' has no values."
        elif distinct == 1:
            reason = f"Target '{target}' has only one distinct value, so a supervised model cannot be trained."
        else:
            reason = f"Target '{target}' has too many distinct values to be used as a class label."
        return skip_supervised(reason, target)

    # n2sem el data train w test
    data = df.select(*used, target).na.drop()
    if data.count() < 2:
        return skip_supervised("Fewer than two rows are left after removing missing values, so a model cannot be trained.", target)
    if kind == "classification":
        data = data.withColumn("label_str", F.col(f"`{target}`").cast("string"))
        indexer = StringIndexer(inputCol="label_str", outputCol="label", handleInvalid="skip").fit(data)
        data = indexer.transform(data)
        label_col = "label"
    else:
        label_col = target
    data = VectorAssembler(inputCols=used, outputCol="features_vec", handleInvalid="skip").transform(data)
    train, test = data.randomSplit([0.8, 0.2], seed=42)
    train_rows = train.count()
    test_rows = test.count()

    if kind == "regression":
        model = LinearRegression(featuresCol="features_vec", labelCol=label_col, maxIter=20).fit(train)
        coefs = model.coefficients
        name = "LinearRegression"
    else:
        model = LogisticRegression(featuresCol="features_vec", labelCol=label_col, maxIter=20).fit(train)
        coefs = model.coefficients if model.numClasses == 2 else model.coefficientMatrix.toArray()[0]
        name = "LogisticRegression"

    preds = model.transform(test)
    if test_rows == 0:
        metrics = {"rmse": None, "mae": None, "r2": None} if kind == "regression" else {"accuracy": None, "f1": None}
    elif kind == "regression":
        ev = RegressionEvaluator(labelCol=label_col, predictionCol="prediction")
        metrics = {m: clean_float(ev.evaluate(preds, {ev.metricName: m})) for m in ["rmse", "mae", "r2"]}
    else:
        ev = MulticlassClassificationEvaluator(labelCol=label_col, predictionCol="prediction")
        metrics = {m: clean_float(ev.evaluate(preds, {ev.metricName: m})) for m in ["accuracy", "f1"]}

    if kind == "classification":
        # nrag3 rakam el class le esmo (0 -> cash, 1 -> card)
        preds = IndexToString(inputCol="prediction", outputCol="predicted_label",
                              labels=indexer.labels).transform(preds)
        sample = preds.select(*used, target, F.col("predicted_label").alias("prediction")).limit(200)
    else:
        sample = preds.select(*used, target, "prediction").limit(200)
    result = {
        "task": "supervised",
        "status": "ok",
        "kind": kind,
        "model": name,
        "target": target,
        "features": used,
        "ignored_features": ignored,
        "train_rows": train_rows,
        "test_rows": test_rows,
        "metrics": metrics,
        "coefficients": {c: clean_float(v) for c, v in zip(used, coefs)},
        "seconds": round(time.time() - start, 2),
    }
    return result, sample


def skip_kmeans(reason, k, ignored):
    return {
        "task": "kmeans", "status": "skipped", "k": k,
        "features": [], "ignored_features": ignored, "reason": reason,
    }, None


def run_kmeans(df, features, k):
    start = time.time()
    nums = numeric_columns(df)
    features = list(dict.fromkeys(features))
    cand = [c for c in features if c in df.columns and c in nums]
    counts = non_null_counts(df, cand)
    used = [c for c in cand if counts[c] > 0]
    ignored = [c for c in features if c not in used]
    if not used:
        return skip_kmeans("There are no numeric features to cluster on.", k, ignored)
    if k < 2:
        return skip_kmeans("K-Means needs k of at least 2.", k, ignored)

    data = df.na.drop(subset=used)
    if data.count() < k:
        return skip_kmeans(f"There are fewer rows without missing values than k={k}, so clustering is not possible.", k, ignored)

    # bnshel el scale 3shan el kmeans y2dar yfr2
    data = VectorAssembler(inputCols=used, outputCol="features_vec", handleInvalid="skip").transform(data)
    data = StandardScaler(inputCol="features_vec", outputCol="scaled", withStd=True, withMean=False).fit(data).transform(data)
    model = KMeans(k=k, seed=42, maxIter=20, featuresCol="scaled", predictionCol="cluster").fit(data)
    preds = model.transform(data)
    sizes = {str(r["cluster"]): int(r["count"]) for r in preds.groupBy("cluster").count().collect()}

    # el silhouette mesh bte4tghal lw fe cluster wa7da bas
    silhouette = None
    if len(sizes) >= 2:
        silhouette = clean_float(ClusteringEvaluator(featuresCol="scaled", predictionCol="cluster").evaluate(preds))
    avgs = preds.groupBy("cluster").avg(*[f"`{c}`" for c in used]).collect()
    centers = []
    for r in sorted(avgs, key=lambda r: r["cluster"]):
        center = {"cluster": int(r["cluster"])}
        for c in used:
            center[c] = clean_float(r[f"avg({c})"])
        centers.append(center)

    sample = preds.select(*used, "cluster").limit(200)
    result = {
        "task": "kmeans",
        "status": "ok",
        "k": k,
        "features": used,
        "ignored_features": ignored,
        "silhouette": silhouette,
        "cluster_sizes": sizes,
        "centers": centers,
        "seconds": round(time.time() - start, 2),
    }
    return result, sample


def run_correlation(df, columns):
    start = time.time()
    nums = numeric_columns(df)
    cand = [c for c in dict.fromkeys(columns) if c in df.columns and c in nums]
    counts = non_null_counts(df, cand)
    used = [c for c in cand if counts[c] > 0]
    ignored = [c for c in dict.fromkeys(columns) if c not in used]
    if len(used) < 2:
        return {
            "task": "correlation", "status": "skipped", "columns": used, "ignored_columns": ignored,
            "reason": "At least two numeric columns are needed to compute a correlation.",
        }

    data = df.na.drop(subset=used)
    if data.count() < 2:
        return {
            "task": "correlation", "status": "skipped", "columns": used, "ignored_columns": ignored,
            "reason": "There are fewer than two rows without missing values, so a correlation cannot be computed.",
        }
    data = VectorAssembler(inputCols=used, outputCol="features_vec", handleInvalid="skip").transform(data)
    arr = Correlation.corr(data, "features_vec", "pearson").head()[0].toArray()
    matrix = [[clean_float(v) for v in row] for row in arr]

    # a7sn 5 azwaag, mn gher nafs el column w mn gher tekrar
    pairs = []
    for i in range(len(used)):
        for j in range(i + 1, len(used)):
            if matrix[i][j] is not None:
                pairs.append({"a": used[i], "b": used[j], "corr": matrix[i][j]})
    pairs.sort(key=lambda p: abs(p["corr"]), reverse=True)

    return {
        "task": "correlation",
        "status": "ok",
        "columns": used,
        "ignored_columns": ignored,
        "matrix": matrix,
        "top_pairs": pairs[:5],
        "seconds": round(time.time() - start, 2),
    }


def skip_time_agg(reason):
    return {"task": "time_agg", "status": "skipped", "reason": reason}, None


def run_time_agg(df, time_col, value_col, granularity, group_col):
    start = time.time()
    if granularity not in ("hour", "day", "month"):
        granularity = "day"

    # el value lazem tkon rakam, wla count bas
    value = None
    if value_col in df.columns and value_col in numeric_columns(df):
        value = F.col(f"`{value_col}`").cast("double")
    avg_e = F.avg(value) if value is not None else F.lit(None).cast("double")
    sum_e = F.sum(value) if value is not None else F.lit(None).cast("double")

    # nrab nesta5dem el time column
    ts = None
    note = None
    if time_col in df.columns:
        dtype = df.schema[time_col].dataType
        if isinstance(dtype, (T.TimestampType, T.TimestampNTZType, T.DateType)):
            ts = F.col(f"`{time_col}`").cast("timestamp")
        elif isinstance(dtype, T.StringType):
            ts = F.to_timestamp(F.col(f"`{time_col}`"))
        if ts is not None and df.filter(ts.isNotNull()).limit(1).count() == 0:
            ts = None
        if ts is None:
            note = f"Column '{time_col}' could not be read as a date/time, so records were grouped by '{{g}}' instead."
    else:
        note = f"Column '{time_col}' was not found in the dataset, so records were grouped by '{{g}}' instead."

    if ts is not None:
        mode = "time"
        key = F.date_format(F.date_trunc(granularity, ts), "yyyy-MM-dd HH:mm:ss")
        key_name = "period"
        df = df.filter(ts.isNotNull())
    else:
        # fallback: group by column
        g = group_col if group_col in df.columns else None
        if g is None:
            strs = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType) and f.name != time_col]
            g = strs[0] if strs else None
        if g is None:
            return skip_time_agg(note.replace(" so records were grouped by '{g}' instead.", " and there is no column to group by instead."))
        mode = "group"
        key = F.col(f"`{g}`").cast("string")
        key_name = "group"
        note = note.format(g=g)

    agg = (
        df.groupBy(key.alias(key_name))
        .agg(F.count(F.lit(1)).alias("count"), avg_e.alias("avg_value"), sum_e.alias("sum_value"))
        .orderBy(key_name)
        .limit(1000)
    )
    rows = [
        {key_name: r[key_name], "count": int(r["count"]),
         "avg_value": clean_float(r["avg_value"]), "sum_value": clean_float(r["sum_value"])}
        for r in agg.collect()
    ]
    result = {
        "task": "time_agg",
        "status": "ok",
        "mode": mode,
        "note": note if mode == "group" else None,
        "rows": rows,
        "seconds": round(time.time() - start, 2),
    }
    return result, agg


def to_spark_path(path):
    # Spark on our EC2 cluster reads S3 through the s3a connector (hadoop-aws)
    if path.startswith("s3://"):
        return "s3a://" + path[len("s3://"):]
    return path


def split_s3(path):
    bucket, key = path[len("s3://"):].split("/", 1)
    return bucket, key


def write_text(text, path):
    if path.startswith("s3://"):
        import boto3
        bucket, key = split_s3(path)
        boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"))
    else:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write(text)


def save_json(obj, path):
    write_text(json.dumps(obj, indent=2), path)


def save_pandas_csv(pdf, path):
    write_text(pdf.to_csv(index=False), path)


TASK_ORDER = ["supervised", "kmeans", "correlation", "time_agg"]


def run_one_task(name, cfg, df, out):
    if name == "supervised":
        res, sample = run_supervised(df, cfg["target"], cfg.get("features", []))
        csv = "supervised_predictions.csv"
    elif name == "kmeans":
        res, sample = run_kmeans(df, cfg.get("features", []), int(cfg.get("k", 3)))
        csv = "kmeans_sample.csv"
    elif name == "correlation":
        res = run_correlation(df, cfg.get("columns", []))
        sample = None
        csv = "correlation.csv"
    else:
        res, sample = run_time_agg(df, cfg["time_col"], cfg.get("value_col"), cfg.get("granularity", "day"), cfg.get("group_col"))
        csv = "time_agg.csv"

    # el csv bte3 kol task
    if res["status"] == "ok":
        if name == "correlation":
            import pandas as pd
            cols = res["columns"]
            pdf = pd.DataFrame(res["matrix"], columns=cols, index=cols)
            pdf.index.name = "column"
            write_text(pdf.to_csv(), f"{out}/{csv}")
        elif sample is not None:
            save_pandas_csv(sample.limit(1000).toPandas(), f"{out}/{csv}")
    return res


def run(config, spark, write_prepared=True):
    start = time.time()
    out = config["output_prefix"].rstrip("/")

    try:
        df = read_dataset(spark, to_spark_path(config["input_path"]), config["format"], config.get("json_multiline", False))
        # nfs3 3dd el partitions le kol el tagareb 3shan el moqarna tkon 3adla
        if int(config.get("partitions", 0)) > 0:
            df = df.repartition(int(config["partitions"]))
        save_json(profile(df, config.get("size_bytes", 0)), f"{out}/profile_before.json")
    except Exception as e:
        save_json({"error": str(e)}, f"{out}/error.json")
        raise

    df, prep_report = prepare(df, config.get("prep", {}))
    df = df.cache()
    if write_prepared:
        df.write.mode("overwrite").parquet(f"{to_spark_path(out)}/prepared")
    save_json(profile(df, config.get("size_bytes", 0)), f"{out}/profile_after.json")

    no_rows = prep_report["rows_after"] == 0
    results = []
    for name in TASK_ORDER:
        if name not in config.get("tasks", {}):
            continue
        t0 = time.time()
        try:
            if no_rows:
                res = {"task": name, "status": "skipped", "reason": "The dataset has no rows left after data preparation."}
            else:
                res = run_one_task(name, config["tasks"][name], df, out)
        except Exception as e:
            res = {"task": name, "status": "error", "reason": str(e)}
        if "seconds" not in res:
            res["seconds"] = round(time.time() - t0, 2)
        save_json(res, f"{out}/{name}.json")
        entry = {"task": name, "status": res["status"], "seconds": res["seconds"]}
        if "reason" in res:
            entry["reason"] = res["reason"]
        results.append(entry)

    summary = {
        "job_id": config["job_id"],
        "workers": config.get("workers"),
        "partitions": config.get("partitions"),
        "tasks": results,
        "total_seconds": round(time.time() - start, 2),
        "prep": prep_report,
    }
    save_json(summary, f"{out}/summary.json")
    return summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    args = ap.parse_args()

    if args.config.startswith("s3://"):
        import boto3
        bucket, key = split_s3(args.config)
        body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    else:
        with open(args.config, encoding="utf-8") as f:
            body = f.read()
    config = json.loads(body)

    spark = SparkSession.builder.appName(f"job-{config['job_id']}").getOrCreate()
    run(config, spark, write_prepared=config.get("write_prepared", True))


if __name__ == "__main__":
    main()
