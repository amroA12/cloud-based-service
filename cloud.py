import json
from datetime import datetime, timezone
from decimal import Decimal
from functools import lru_cache

import boto3
from botocore.exceptions import ClientError

import config
import helpers


# el clients byt3emelo lazy 3ashan el import ma yehtagsh credentials
@lru_cache(maxsize=None)
def _s3():
    return boto3.client("s3", region_name=config.REGION)


@lru_cache(maxsize=None)
def _emr():
    return boto3.client("emr", region_name=config.REGION)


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


def save_dataset(doc):
    _dynamodb().Table("datasets").put_item(Item=doc)


def get_dataset(dataset_id):
    resp = _dynamodb().Table("datasets").get_item(Key={"dataset_id": dataset_id})
    return _clean(resp["Item"])


def list_datasets():
    items = _scan("datasets")
    return sorted(items, key=lambda d: d.get("uploaded_at") or "", reverse=True)


def save_job(doc):
    _dynamodb().Table("jobs").put_item(Item=doc)


def list_jobs():
    items = _scan("jobs")
    return sorted(items, key=lambda d: d.get("created_at") or "", reverse=True)


def find_cluster():
    token = None
    while True:
        args = {"ClusterStates": ["WAITING", "RUNNING"]}
        if token:
            args["Marker"] = token
        resp = _emr().list_clusters(**args)
        for c in resp["Clusters"]:
            if c["Name"] == config.CLUSTER_NAME:
                return c["Id"]
        token = resp.get("Marker")
        if not token:
            break
    raise RuntimeError("The Spark cluster is not running. Start it first.")


def submit_job(job_id, config_uri):
    cluster_id = find_cluster()
    step = {
        "Name": job_id,
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode",
                "client",
                f"s3://{config.BUCKET}/code/job.py",
                "--config",
                config_uri,
            ],
        },
    }
    resp = _emr().add_job_flow_steps(JobFlowId=cluster_id, Steps=[step])
    return (cluster_id, resp["StepIds"][0])


def refresh_job(job_doc):
    if job_doc["status"] in ("completed", "failed"):
        return job_doc

    try:
        resp = _emr().describe_step(ClusterId=job_doc["cluster_id"], StepId=job_doc["emr_step_id"])
    except ClientError as e:
        job_doc["status"] = "failed"
        job_doc["error"] = str(e.response.get("Error", {}).get("Message", e))
        job_doc["ended_at"] = datetime.now(timezone.utc).isoformat()
        save_job(job_doc)
        return job_doc

    step = resp["Step"]
    job_doc["status"] = helpers.map_state(step["Status"]["State"])
    start, end = helpers.extract_times(step)
    if start is not None:
        job_doc["started_at"] = start.isoformat()
    if end is not None:
        job_doc["ended_at"] = end.isoformat()

    if job_doc["status"] == "failed":
        err = read_json(f"results/{job_doc['job_id']}/error.json")
        if err and err.get("error"):
            job_doc["error"] = err["error"]
        else:
            job_doc["error"] = step["Status"].get("FailureDetails", {}).get("Message") or "The job failed."

    save_job(job_doc)
    return job_doc
