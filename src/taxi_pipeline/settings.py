"""Period and storage locations."""

from datetime import datetime
from pathlib import Path

MONTHS = ["2023-01", "2023-02", "2023-03"]
# Counted on the API on 2026-12-26. A different total is only a warning.
EXPECTED_TRIPS = {"2023-01": 414_478, "2023-02": 446_745, "2023-03": 585_216}

API_URL = "https://data.cityofchicago.org/resource"

BUCKET = "lake"
S3_ENDPOINT = "http://seaweedfs:8333"
SAMPLE_DIR = Path("/opt/airflow/tests/fixtures")

ZONES_KEY = "bronze/community_areas/community_areas.csv"
SILVER_TRIPS = f"s3a://{BUCKET}/silver/trips"
SILVER_REJECTED = f"s3a://{BUCKET}/silver/rejected_trips"
GOLD = f"s3a://{BUCKET}/gold"


def month_of_run(logical_date: datetime | None) -> str:
    """Month processed by a run, as YYYY-MM. Refuses any month that is not configured."""
    month = logical_date.strftime("%Y-%m") if logical_date else None
    if month not in MONTHS:
        raise ValueError(f"No month to process for logical date {logical_date}. Months: {MONTHS}")
    return month


def bronze_trips_prefix(month: str) -> str:
    year, number = month.split("-")
    return f"bronze/trips/year={year}/month={number}/"
