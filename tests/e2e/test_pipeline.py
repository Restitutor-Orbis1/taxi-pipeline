"""Runs the three months on the running stack, then checks what the BI team gets.

The stack must be in offline mode: the expected values come from the sample, and that mode has
its own volumes, so real data is never overwritten.

If the months were already processed, they are processed again: a rerun must give the same tables.
"""

import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg2
import pytest
import requests

from taxi_pipeline.publish import publish

from .expected import expected_gold

AIRFLOW = "http://localhost:8080"
DAG = f"{AIRFLOW}/api/v2/dags/taxi_pipeline"
PASSWORDS = Path("/opt/airflow/passwords.json")
FIXTURES = Path(__file__).parents[1] / "fixtures"
COLUMNS = {
    "daily_revenue": "trip_month, trip_date, trips, revenue_usd, fare_usd, tips_usd, tolls_usd, "
    "extras_usd, avg_revenue_usd",
    "trip_duration": "trip_month, trip_date, trip_hour, trips, timed_trips, total_seconds, "
    "avg_seconds, median_seconds, avg_miles",
    "top_pickup_zones": "trip_month, pickup_area_id, zone_name, trips, revenue_usd, trips_rank",
}
TIMEOUT_SECONDS = 1200


def log_in(password: str) -> requests.Response:
    login = {"username": "admin", "password": password}
    return requests.post(f"{AIRFLOW}/auth/token", json=login, timeout=30)


@pytest.fixture(scope="module")
def airflow() -> requests.Session:
    session = requests.Session()
    token = log_in(json.loads(PASSWORDS.read_text())["admin"]).json()["access_token"]
    session.headers["Authorization"] = f"Bearer {token}"
    return session


def get_runs(airflow: requests.Session) -> list[dict]:
    response = airflow.get(f"{DAG}/dagRuns", params={"order_by": "logical_date"}, timeout=30)
    response.raise_for_status()
    return response.json()["dag_runs"]


@pytest.fixture(scope="module")
def finished_runs(airflow) -> list[dict]:
    """Start the three months, or start them again, and wait until they are done."""
    if os.environ["TRIPS_SOURCE"] != "sample":
        pytest.fail("Start the stack with --env-file config/offline.env before this test.")
    started = datetime.now(UTC)
    for run in get_runs(airflow):
        body = {
            "dag_run_id": run["dag_run_id"],
            "dry_run": False,
            "only_failed": False,
            "reset_dag_runs": True,
        }
        airflow.post(f"{DAG}/clearTaskInstances", json=body, timeout=30).raise_for_status()
    airflow.patch(DAG, json={"is_paused": False}, timeout=30).raise_for_status()

    deadline = time.monotonic() + TIMEOUT_SECONDS
    shown = None
    while time.monotonic() < deadline:
        runs = get_runs(airflow)
        states = [f"{run['logical_date'][:7]} {run['state']}" for run in runs]
        if states != shown:
            print(f"{datetime.now():%H:%M:%S}", ", ".join(states), flush=True)
            shown = states
        assert not [run for run in runs if run["state"] == "failed"], states
        if len(runs) >= 3 and all(run["state"] == "success" for run in runs):
            assert all(datetime.fromisoformat(run["end_date"]) > started for run in runs)
            return runs
        time.sleep(5)
    pytest.fail(f"Not finished after {TIMEOUT_SECONDS} s: {shown}")


def read_table(table: str) -> list[tuple]:
    """Read a table as the BI user, with every value as text."""
    connection = psycopg2.connect(os.environ["BI_DATABASE_URL"])
    try:
        with connection.cursor() as cursor:
            columns = ", ".join(f"{name}::text" for name in COLUMNS[table].split(", "))
            cursor.execute(f"SELECT {columns} FROM {table}")
            return cursor.fetchall()
    finally:
        connection.close()


def test_login():
    assert log_in("wrong").status_code == 401


def test_exactly_the_three_months_ran(finished_runs, airflow):
    assert [run["logical_date"][:10] for run in finished_runs] == [
        "2023-01-01",
        "2023-02-01",
        "2023-03-01",
    ]
    for run in finished_runs:
        url = f"{DAG}/dagRuns/{run['dag_run_id']}/taskInstances"
        tasks = airflow.get(url, timeout=30).json()["task_instances"]
        assert {task["task_id"]: task["state"] for task in tasks} == dict.fromkeys(
            ["ingest", "silver", "quality", "gold", "publish"], "success"
        )


@pytest.mark.parametrize("table", COLUMNS)
def test_postgres_matches_the_sample(finished_runs, table):
    rows = read_table(table)
    expected = expected_gold(FIXTURES)[table]
    assert len(rows) == len(expected)
    assert set(rows) == expected


def test_bi_user_cannot_write(finished_runs):
    connection = psycopg2.connect(os.environ["BI_DATABASE_URL"])
    try:
        with (
            pytest.raises(psycopg2.errors.InsufficientPrivilege),
            connection,
            connection.cursor() as cursor,
        ):
            cursor.execute("DELETE FROM daily_revenue")
    finally:
        connection.close()


def test_failed_publish_leaves_the_three_tables_unchanged(finished_runs):
    before = {table: sorted(read_table(table), key=str) for table in COLUMNS}
    day = datetime(2023, 1, 10).date()
    names = {table: columns.split(", ") for table, columns in COLUMNS.items()}
    tables = {
        "daily_revenue": (names["daily_revenue"], [("2023-01", day, 1, 1, 1, 1, 1, 1, 1)]),
        "trip_duration": (names["trip_duration"], [("2023-01", day, 1, 1, 1, 1, 1, 1, 1)]),
        # The last insert fails: a zone must have a name.
        "top_pickup_zones": (names["top_pickup_zones"], [("2023-01", 8, None, 1, 1, 1)]),
    }
    connection = psycopg2.connect(os.environ["GOLD_DATABASE_URL"])
    try:
        with pytest.raises(psycopg2.errors.NotNullViolation):
            publish(connection, "2023-01", tables)
    finally:
        connection.close()
    assert {table: sorted(read_table(table), key=str) for table in COLUMNS} == before
