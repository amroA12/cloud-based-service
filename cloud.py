import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from functools import lru_cache

import boto3
from botocore.exceptions import ClientError

import config


# el clients byt3emelo lazy 3ashan el import ma yehtagsh credentials
@lru_cache(maxsize=None)
def _s3():
    return boto3.client("s3", region_name=config.REGION)


@lru_cache(maxsize=None)
def _dynamodb():
    return boto3.resource("dynamodb", region_name=config.REGION)


def _clean(x):
    # DynamoDB bterga3 Decimal, hawelha le int aw float
    if isinstance(x, Decimal):
        return int(x) if x == x.to_integral_value() else float(x)
    if isinstance(x, list):
        return [_clean(i) for i in x]
    if isinstance(x, dict):
        return {k: _clean(v) for k, v in x.items()}
    return x


def _scan(table_name):
    table = _dynamodb().Table(table_name)
    resp = table.scan()
    items = resp["Items"]
    while "LastEvaluatedKey" in resp:
        resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
        items += resp["Items"]
    return [_clean(i) for i in items]


def upload_file(fileobj, size, dest_path):
    _s3().upload_fileobj(fileobj, config.BUCKET, dest_path)
    return f"s3://{config.BUCKET}/{dest_path}"


def write_text(path_in_bucket, text):
    _s3().put_object(Bucket=config.BUCKET, Key=path_in_bucket, Body=text.encode("utf-8"))
    return f"s3://{config.BUCKET}/{path_in_bucket}"


def read_bytes(path_in_bucket):
    resp = _s3().get_object(Bucket=config.BUCKET, Key=path_in_bucket)
    return resp["Body"].read()


def read_json(path_in_bucket):
    try:
        return json.loads(read_bytes(path_in_bucket))
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise


def list_outputs(job_id):
    prefix = f"results/{job_id}/"
    out = []
    token = None
    while True:
        args = {"Bucket": config.BUCKET, "Prefix": prefix, "Delimiter": "/"}
        if token:
            args["ContinuationToken"] = token
        resp = _s3().list_objects_v2(**args)
        # Contents bs el files el mobashra, el sub-folders fe CommonPrefixes
        for obj in resp.get("Contents", []):
            name = obj["Key"][len(prefix):]
            if name != "":
                out.append((name, obj["Size"]))
        if not resp.get("IsTruncated"):
            break
        token = resp["NextContinuationToken"]
    return out


def _to_dynamo(x):
    # DynamoDB mabt2balsh float, lazem Decimal
    if isinstance(x, float):
        return Decimal(str(x))
    if isinstance(x, list):
        return [_to_dynamo(i) for i in x]
    if isinstance(x, dict):
        return {k: _to_dynamo(v) for k, v in x.items()}
    return x


def list_benchmarks():
    """benchmark.json documents, newest first."""
    out = []
    token = None
    while True:
        args = {"Bucket": config.BUCKET, "Prefix": "benchmarks/", "Delimiter": "/"}
        if token:
            args["ContinuationToken"] = token
        resp = _s3().list_objects_v2(**args)
        for p in resp.get("CommonPrefixes", []):
            doc = read_json(p["Prefix"] + "benchmark.json")
            if doc:
                out.append(doc)
        if not resp.get("IsTruncated"):
            break
        token = resp["NextContinuationToken"]
    return sorted(out, key=lambda d: d.get("started_at") or "", reverse=True)


def save_dataset(doc):
    _dynamodb().Table("datasets").put_item(Item=_to_dynamo(doc))


def get_dataset(dataset_id):
    resp = _dynamodb().Table("datasets").get_item(Key={"dataset_id": dataset_id})
    return _clean(resp["Item"])


def list_datasets():
    items = _scan("datasets")
    return sorted(items, key=lambda d: d.get("uploaded_at") or "", reverse=True)


def save_job(doc):
    _dynamodb().Table("jobs").put_item(Item=_to_dynamo(doc))


def list_jobs():
    items = _scan("jobs")
    return sorted(items, key=lambda d: d.get("created_at") or "", reverse=True)


def get_job(job_id):
    resp = _dynamodb().Table("jobs").get_item(Key={"job_id": job_id})
    item = resp.get("Item")
    return _clean(item) if item else None


def submit_job(job_id):
    # the job document is already saved as "queued"; start the runner in the background
    import sparkrun
    return sparkrun.start_job_process(job_id)


def _pid_alive(pid):
    try:
        os.kill(int(pid), 0)
    except (OSError, ValueError, TypeError):
        return False
    return True


def refresh_job(job_doc):
    # the runner writes the status to DynamoDB, so we just read the latest copy
    if job_doc["status"] in ("completed", "failed"):
        return job_doc
    latest = get_job(job_doc["job_id"]) or job_doc
    pid = latest.get("runner_pid")
    if latest["status"] in ("queued", "running") and pid and not _pid_alive(pid):
        latest["status"] = "failed"
        latest["error"] = latest.get("error") or "The job runner stopped before the job finished."
        latest["ended_at"] = datetime.now(timezone.utc).isoformat()
        save_job(latest)
    return latest
