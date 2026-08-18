import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# The worker interpreter must match the driver, or every job dies with
# PYTHON_VERSION_MISMATCH. pytest does not source env.sh, so pin it here too.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")


@pytest.fixture(scope="session")
def spark():
    """One small session for the whole test run.

    Session-scoped because a SparkSession costs several seconds to build; a
    per-test session would make the suite unusable. local[2] with 1 shuffle
    partition keeps the fixture from allocating a cluster's worth of threads.
    """
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.appName("navlake-tests")
        .master("local[2]")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
