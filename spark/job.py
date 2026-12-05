import math
import re
import sys
import time
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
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
    used = [c for c in features if c in nums and c in df.columns]
    ignored = [c for c in features if c not in used]
    if not used:
        return skip_supervised("There are no numeric features to train a model on.", target)

    kind = supervised_kind(df, target)
    if kind == "none":
        if target in nums:
            reason = f"Target '{target}' has only one distinct value, so a supervised model cannot be trained."
        else:
            reason = f"Target '{target}' has too many distinct values to be used as a class label."
        return skip_supervised(reason, target)

    # n2sem el data train w test
    data = df.select(*used, target).na.drop()
    if kind == "classification":
        data = data.withColumn("label_str", F.col(f"`{target}`").cast("string"))
        data = StringIndexer(inputCol="label_str", outputCol="label", handleInvalid="skip").fit(data).transform(data)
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
    used = [c for c in features if c in df.columns and c in nums]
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
    used = [c for c in dict.fromkeys(columns) if c in df.columns and c in nums]
    if len(used) < 2:
        return {
            "task": "correlation", "status": "skipped", "columns": used,
            "reason": "At least two numeric columns are needed to compute a correlation.",
        }

    data = df.na.drop(subset=used)
    if data.count() < 2:
        return {
            "task": "correlation", "status": "skipped", "columns": used,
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
        "matrix": matrix,
        "top_pairs": pairs[:5],
        "seconds": round(time.time() - start, 2),
    }
