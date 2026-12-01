import os
import sys

import pytest

# el windows mehtaga el python da bel zabt
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "spark"))

from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    # hena bn3ml el spark session
    s = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture
def trips_df(spark):
    path = os.path.join(ROOT, "sample_data", "small_trips.csv")
    return spark.read.csv(path, header=True, inferSchema=True)
