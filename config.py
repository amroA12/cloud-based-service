import os

REGION = os.environ.get("REGION", "eu-north-1")
BUCKET = os.environ.get("BUCKET", "")

# Spark standalone cluster that runs on our EC2 instances (master + workers)
SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://localhost:7077")
SPARK_MASTER_UI = os.environ.get("SPARK_MASTER_UI", "http://localhost:8080")
SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")
# python used by the driver and the executors (same path on every node)
PYSPARK_PYTHON = os.environ.get("PYSPARK_PYTHON", "python3")

# every worker instance (c7i-flex.large) has 2 vCPUs
CORES_PER_WORKER = int(os.environ.get("CORES_PER_WORKER", "2"))
EXECUTOR_MEMORY = os.environ.get("EXECUTOR_MEMORY", "2g")
DRIVER_MEMORY = os.environ.get("DRIVER_MEMORY", "2g")
WORKER_CHOICES = [1, 2, 4, 8]
# same number of partitions for every cluster size, so runs are comparable
PARTITIONS = int(os.environ.get("PARTITIONS", "64"))

# local folder for job logs on the master
LOG_DIR = os.environ.get("LOG_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs"))
