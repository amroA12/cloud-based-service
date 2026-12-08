import json
import re
import uuid
from io import BytesIO

import pandas as pd
import pyarrow.parquet as pq

MAX_JSON_ARRAY = 100 * 1024 * 1024
SAMPLE_ROWS = 200


def clean_name(name):
    n = re.sub(r"[^\w]", "_", name.strip())
    if n == "":
        return "col"
    if n[0].isdigit():
        n = "c_" + n
    return n


def clean_columns(cols):
    # nafs el de-dupe bta3 job.read_dataset
    seen = set()
    out = []
    for c in cols:
        n = clean_name(str(c))
        base = n
        i = 2
        while n in seen:
            n = f"{base}_{i}"
            i += 1
        seen.add(n)
        out.append(n)
    return out


def fail(msg):
    return {"ok": False, "error": msg}


def inspect_upload(filename, data):
    ext = filename.lower().rsplit(".", 1)[-1] if "." in filename else ""
    if ext not in ("csv", "json", "parquet"):
        return fail("Unsupported file type. Please upload a .csv, .json or .parquet file.")
    if not data:
        return fail("The file is empty.")

    num_rows = None
    multiline = False
    try:
        if ext == "csv":
            # el header el kheam el awel 3shan el tekrar yeb2a zay spark
            raw = pd.read_csv(BytesIO(data), header=None, nrows=1, dtype=str).iloc[0].tolist()
            df = pd.read_csv(BytesIO(data), header=0, names=clean_columns(raw), nrows=SAMPLE_ROWS)
        elif ext == "json":
            if data.lstrip()[:1] == b"[":
                if len(data) > MAX_JSON_ARRAY:
                    return fail("This JSON array file is too big (over 100 MB). Please convert it to JSON Lines and upload again.")
                records = json.loads(data)
                if not isinstance(records, list) or not all(isinstance(r, dict) for r in records):
                    return fail("The JSON file must be a list of objects.")
                df = pd.DataFrame(records[:SAMPLE_ROWS])
                multiline = True
            else:
                df = pd.read_json(BytesIO(data), lines=True, nrows=SAMPLE_ROWS)
        else:
            pf = pq.ParquetFile(BytesIO(data))
            num_rows = pf.metadata.num_rows
            batch = next(pf.iter_batches(batch_size=SAMPLE_ROWS), None)
            if batch is None:
                return fail("The file has no rows.")
            df = batch.to_pandas()
    except Exception as e:
        return fail(f"Could not read the file as {ext}: {e}")

    if len(df.columns) == 0:
        return fail("The file has no columns.")
    if len(df) == 0:
        return fail("The file has no rows.")

    df.columns = clean_columns(df.columns)
    nums = [c for c in df.columns
            if pd.api.types.is_numeric_dtype(df[c]) and not pd.api.types.is_bool_dtype(df[c])
            and df[c].notna().any()]
    return {
        "ok": True,
        "format": ext,
        "columns": list(df.columns),
        "numeric_columns": nums,
        "preview": df.head(5).reset_index(drop=True),
        "json_multiline": multiline,
        "num_rows": num_rows,
    }


def build_job_config(job_id, dataset, bucket, prep, tasks, workers=1, partitions=0):
    if not tasks:
        raise ValueError("Pick at least one task to run.")

    # kol task leha el columns el lazma
    sup = tasks.get("supervised")
    if sup is not None and (not sup.get("target") or not sup.get("features")):
        raise ValueError("Supervised learning needs a target column and at least one feature.")
    km = tasks.get("kmeans")
    if km is not None and not km.get("features"):
        raise ValueError("K-Means needs at least one feature column.")
    co = tasks.get("correlation")
    if co is not None and not co.get("columns"):
        raise ValueError("Correlation needs at least one column.")
    ta = tasks.get("time_agg")
    if ta is not None and not ta.get("time_col"):
        raise ValueError("Time aggregation needs a time column.")

    return {
        "job_id": job_id,
        "input_path": dataset["s3_path"],
        "format": dataset["format"],
        "json_multiline": dataset["json_multiline"],
        "size_bytes": dataset["size_bytes"],
        "output_prefix": f"s3://{bucket}/results/{job_id}",
        "prep": prep,
        "tasks": tasks,
        "workers": int(workers),
        "partitions": int(partitions),
    }


def speedup_table(times):
    """times: {workers: average seconds}. Returns rows with speedup and efficiency (baseline = 1 worker)."""
    if 1 not in times or not times[1]:
        raise ValueError("The 1-worker run is needed as the baseline.")
    t1 = times[1]
    rows = []
    for n in sorted(times):
        tn = times[n]
        sp = t1 / tn if tn else None
        rows.append({
            "workers": n,
            "seconds": round(tn, 2),
            "speedup": round(sp, 2) if sp is not None else None,
            "efficiency": round(sp / n, 2) if sp is not None else None,
        })
    return rows


def new_id(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:8]}"
