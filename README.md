# Cloud-Based Parallel Data Processing Service

Cloud and Distributed Systems (SICT 4313) — Islamic University of Gaza.

A web application where a user uploads a dataset, inspects and prepares it, and runs
Spark analytics / machine-learning tasks on a Spark cluster in AWS. Results are saved
in S3 and can be viewed and downloaded in the app. The same job can be repeated on
1, 2, 4 and 8 workers to measure speedup and efficiency.

## Architecture

```
 Browser ──HTTP:8501──► Master EC2 (m7i-flex.large)
                         ├─ Streamlit web app (app.py)
                         ├─ Spark master  (spark://<private-ip>:7077, UI :8080)
                         └─ job runner → spark-submit (driver, client mode)
                                   │  executors
                ┌──────────────────┼──────────────────┐
           Worker EC2 #1     Worker EC2 #2   ...  Worker EC2 #8   (c7i-flex.large, 2 vCPU each)
                └──────── read / write data with s3a ─┘
 Amazon S3:       uploads/ (datasets), jobs/ (job configs), results/ (outputs), benchmarks/
 Amazon DynamoDB: datasets table, jobs table (job status and history)
```

* **Spark standalone cluster on EC2.** Every worker is one EC2 instance with 2 vCPUs.
  A job on *n* workers is submitted with `spark.executor.cores=2` and
  `spark.cores.max=2n`, so it gets exactly one executor on *n* different workers.
* **Same parameters for every cluster size**: the data is repartitioned to the same
  number of partitions (64) before processing.
* **IAM role** on the instances gives access to S3 and DynamoDB (no keys in the code).

## Web interface

* Two languages: **English** and **Arabic** (right-to-left), switched from the sidebar.
* Numbered steps: Home → 1. Upload data → 2. New job → 3. Jobs → 4. Results → 5. Performance.
* Every page starts with a short explanation, and every result has a one-line meaning
  (accuracy, silhouette, correlation, speedup, efficiency).
* Texts are in `i18n.py`; `ui.py` has the right-to-left layout for Arabic.

## Features

| Requirement | Where |
|---|---|
| Upload CSV / JSON / Parquet, basic info | *Upload dataset* page (`helpers.inspect_upload`) |
| Datasets stored in S3, Spark reads from S3 | `cloud.upload_file`, `spark/job.py` (`s3a://`) |
| Job status (queued, running, completed, failed), times, errors, history | *Jobs* page, `runner.py`, DynamoDB `jobs` |
| Data measures (rows, columns, types, missing, distinct, min/max/mean, size) | `profile()` in `spark/job.py` |
| Data operations (remove duplicates, drop / fill missing values) | `prepare()` in `spark/job.py` |
| Supervised learning (Logistic / Linear Regression) | `run_supervised()` |
| Unsupervised learning (K-Means) | `run_kmeans()` |
| Correlation analysis, time-based aggregation | `run_correlation()`, `run_time_agg()` |
| Performance evaluation 1/2/4/8 workers, speedup, efficiency, charts | *Performance* page, `bench.py` |

## Files

```
app.py            Streamlit web app (pages: Home, Upload, New job, Jobs, Results, Performance)
i18n.py           English / Arabic texts of the app
ui.py             page titles and right-to-left layout for Arabic
cloud.py          S3 and DynamoDB access, job submission and status
sparkrun.py       builds the spark-submit command, runs a job, checks live workers
runner.py         background process that runs one job and updates its status
bench.py          runs a job on 1, 2, 4, 8 workers (3 times each) and computes speedup
spark/job.py      the PySpark job: profile, prepare, 4 analytics tasks
helpers.py        upload checks, job config, speedup table
tools/            get_covertype.py (download dataset), add_dataset.py (register a big file)
deploy/           setup_aws.sh, cluster.sh, node_setup.sh (EC2 user data), update_app.sh, run.sh
tests/            pytest tests (python -m pytest)
```

## Deploy on AWS (CloudShell)

```bash
git clone https://github.com/amroA12/cloud-based-service.git   # or upload the zip to CloudShell
cd cloud-based-service
bash deploy/setup_aws.sh          # bucket (+ code upload), tables, IAM role, security group, master + 8 workers
bash deploy/cluster.sh status     # see the instances and the public IP of the master
bash deploy/cluster.sh stop       # stop everything after the experiments
```

The master downloads the code from `s3://<bucket>/code/app.tgz`. After changing the code run
`bash deploy/push_code.sh` in CloudShell and `sudo bash /opt/sparkapp/code/deploy/update_app.sh` on the master.

Open `http://<master public IP>:8501`. Stopped instances can be started again with
`bash deploy/cluster.sh start` (or `start 4` for the master and 4 workers).

## Run the tests locally

```bash
pip install -r requirements-dev.txt
python -m pytest -q
```
