import logging

import pytest
from pyspark.sql import SparkSession

from taxi_pipeline.lake import TRIP_COLUMNS

# Spark's Python bridge logs once more after pytest has closed its output.
logging.getLogger("py4j").setLevel(logging.WARNING)

# A normal trip. Each test changes only the values it is about.
TRIP = dict.fromkeys(TRIP_COLUMNS) | {
    "trip_id": "trip",
    "taxi_id": "taxi",
    "trip_start_timestamp": "2023-01-10T08:15:00.000",
    "trip_end_timestamp": "2023-01-10T08:30:00.000",
    "trip_seconds": "600",
    "trip_miles": "5",
    "pickup_community_area": "8",
    "fare": "10",
    "tips": "2",
    "tolls": "0",
    "extras": "0",
    "trip_total": "12",
    "payment_type": "Cash",
    "company": "City Service",
}


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def raw_trips(spark):
    """Build bronze rows: raw_trips({"trip_id": "a"}, {"trip_id": "b", "fare": None})."""

    def build(*changes: dict):
        rows = [tuple((TRIP | change)[column] for column in TRIP_COLUMNS) for change in changes]
        return spark.createDataFrame(rows, ", ".join(f"{column} string" for column in TRIP_COLUMNS))

    return build
