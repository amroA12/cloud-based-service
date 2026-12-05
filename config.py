import os

REGION = os.environ.get("REGION", "us-east-1")
BUCKET = os.environ.get("BUCKET", "")
CLUSTER_NAME = os.environ.get("CLUSTER_NAME", "spark-app-cluster")
