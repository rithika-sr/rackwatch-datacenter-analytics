import os
import time
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"

# PySpark converts collected timestamps to the Python process's local zone; pin it to UTC
# so test expectations match the pipeline's UTC semantics on any machine.
os.environ["TZ"] = "UTC"
time.tzset()


def _ensure_java() -> None:
    """Point JAVA_HOME at a Java 17 install on macOS dev machines if none is set."""
    if os.environ.get("JAVA_HOME"):
        return
    for candidate in ("/opt/homebrew/opt/openjdk@17", "/usr/local/opt/openjdk@17"):
        if Path(candidate).exists():
            os.environ["JAVA_HOME"] = candidate
            return


@pytest.fixture(scope="session")
def spark():
    """Plain local SparkSession for transform unit tests (no Iceberg needed)."""
    _ensure_java()
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("rackwatch-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
