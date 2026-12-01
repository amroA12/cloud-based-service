import os

PROJECT_ID = os.environ.get("PROJECT_ID", "")
REGION = os.environ.get("REGION", "us-central1")
BUCKET = os.environ.get("BUCKET", f"{PROJECT_ID}-spark-data")
CLUSTER = os.environ.get("CLUSTER", "spark-app-cluster")
