from datetime import datetime
from decimal import Decimal

import pytest

from taxi_pipeline import silver
from taxi_pipeline.lake import TRIP_COLUMNS
from taxi_pipeline.silver import split_trips


@pytest.fixture(scope="module")
def reasons(raw_trips):
    """Reject reasons of many trips, checked in one Spark job. A kept trip has none."""
    changes = {
        "normal": {},
        "no taxi": {"taxi_id": None},
        "blank start": {"trip_start_timestamp": " "},
        "unreadable end": {"trip_end_timestamp": "oops"},
        "end before start": {"trip_end_timestamp": "2023-01-10T08:14:59.000"},
        "end equals start": {"trip_end_timestamp": "2023-01-10T08:15:00.000"},
        "14400 s": {"trip_seconds": "14400"},
        "14401 s": {"trip_seconds": "14401"},
        "1 s": {"trip_seconds": "1"},
        "0 s": {"trip_seconds": "0"},
        "no seconds": {"trip_seconds": None},
        "unreadable seconds": {"trip_seconds": "abc"},
        "fare 0.01": {"fare": "0.01"},
        "fare 0": {"fare": "0"},
        "no fare": {"fare": None},
        "total 0": {"trip_total": "0"},
        "no total": {"trip_total": ""},
        "several": {
            "trip_end_timestamp": "2023-01-10T08:00:00.000",
            "trip_seconds": "-5",
            "fare": "-1",
            "trip_total": None,
        },
    }
    raw = raw_trips(*({"trip_id": name} | change for name, change in changes.items()))
    kept, rejected = split_trips(raw, "2023-01")
    found = {row.trip_id: [] for row in kept.select("trip_id").collect()}
    return found | {row.trip_id: row.reject_reasons for row in rejected.collect()}


@pytest.mark.parametrize(
    ("trip", "expected"),
    [
        ("normal", []),
        ("no taxi", ["MISSING_KEY"]),
        ("blank start", ["MISSING_KEY"]),
        ("unreadable end", ["MISSING_KEY"]),
        ("end before start", ["END_BEFORE_START"]),
        ("end equals start", []),
        ("1 s", []),
        ("14400 s", []),
        ("14401 s", ["BAD_DURATION"]),
        ("0 s", ["BAD_DURATION"]),
        ("no seconds", ["BAD_DURATION"]),
        ("unreadable seconds", ["BAD_DURATION"]),
        ("fare 0.01", []),
        ("fare 0", ["BAD_FARE"]),
        ("no fare", ["BAD_FARE"]),
        ("total 0", []),
        ("no total", ["MISSING_TOTAL"]),
        ("several", ["END_BEFORE_START", "BAD_DURATION", "BAD_FARE", "MISSING_TOTAL"]),
    ],
)
def test_hard_rules(reasons, trip, expected):
    assert reasons[trip] == expected


def test_trips_without_an_id_are_all_rejected(raw_trips):
    raw = raw_trips({"trip_id": None}, {"trip_id": None}, {"trip_id": " "})
    kept, rejected = split_trips(raw, "2023-01")
    assert kept.count() == 0
    assert [row.reject_reasons for row in rejected.collect()] == [["MISSING_KEY"]] * 3


def test_rejected_trips_keep_their_original_values(raw_trips):
    raw = raw_trips({"trip_seconds": "abc", "company": " Odd,  Name "})
    row = split_trips(raw, "2023-01")[1].first()
    assert row.asDict() == raw.first().asDict() | {
        "reject_reasons": ["BAD_DURATION"],
        "trip_month": "2023-01",
    }


def test_duplicates_keep_the_same_row_in_any_order(raw_trips):
    rows = [
        {"trip_id": "a", "trip_total": "99", "trip_end_timestamp": "2023-01-10T08:15:00.000"},
        {"trip_id": "a", "trip_total": "5"},
        {"trip_id": "a", "trip_total": "20"},
        {"trip_id": "b", "company": "One"},
        {"trip_id": "b", "company": "Two"},
    ]
    results = []
    for order in (rows, rows[::-1]):
        kept, _ = split_trips(raw_trips(*order), "2023-01")
        results.append({row.trip_id: row for row in kept.collect()})
    assert results[0] == results[1]
    assert len(results[0]) == 2
    assert results[0]["a"].total_usd == Decimal("20.00")


def test_miles_and_flags(raw_trips):
    raw = raw_trips(
        {"trip_id": "zero", "trip_miles": "0"},
        {"trip_id": "missing", "trip_miles": None},
        {"trip_id": "unreadable", "trip_miles": "abc"},
        {"trip_id": "negative", "trip_miles": "-1"},
        {"trip_id": "100 mph", "trip_miles": "100", "trip_seconds": "3600"},
        {"trip_id": "over 100 mph", "trip_miles": "100.01", "trip_seconds": "3600"},
    )
    kept, _ = split_trips(raw, "2023-01")
    found = {
        row.trip_id: (row.trip_miles, row.is_zero_distance, row.is_implausible_speed)
        for row in kept.collect()
    }
    assert found == {
        "zero": (Decimal("0.00"), True, False),
        "missing": (None, False, False),
        "unreadable": (None, False, False),
        "negative": (None, False, False),
        "100 mph": (Decimal("100.00"), False, False),
        "over 100 mph": (Decimal("100.01"), False, True),
    }


def test_total_mismatch(raw_trips):
    parts = {"fare": "10", "tips": "2", "tolls": "1", "extras": "0.50"}
    raw = raw_trips(
        parts | {"trip_id": "equal", "trip_total": "13.50"},
        parts | {"trip_id": "0.01 above", "trip_total": "13.51"},
        parts | {"trip_id": "0.02 above", "trip_total": "13.52"},
        parts | {"trip_id": "0.01 below", "trip_total": "13.49"},
        parts | {"trip_id": "0.02 below", "trip_total": "13.48"},
        # An empty amount counts as 0.
        {"trip_id": "empty, equal", "tips": None, "tolls": "", "extras": None, "trip_total": "10"},
        {"trip_id": "empty, above", "tips": None, "tolls": "", "extras": None, "trip_total": "11"},
    )
    kept, _ = split_trips(raw, "2023-01")
    assert {row.trip_id: row.is_total_mismatch for row in kept.collect()} == {
        "equal": False,
        "0.01 above": False,
        "0.02 above": True,
        "0.01 below": False,
        "0.02 below": True,
        "empty, equal": False,
        "empty, above": True,
    }


def test_clock_change_keeps_the_source_time(raw_trips):
    # 02:30 on 2023-03-12 does not exist in Chicago.
    times = {
        "trip_start_timestamp": "2023-03-12T02:30:00.000",
        "trip_end_timestamp": "2023-03-12T03:30:00.000",
    }
    raw = raw_trips(times)
    row = split_trips(raw, "2023-03")[0].first()
    assert row.trip_start_at == datetime(2023, 3, 12, 2, 30)
    assert row.trip_end_at == datetime(2023, 3, 12, 3, 30)
    assert (row.trip_hour, row.trip_month) == (2, "2023-03")


def test_payment_types_and_companies_are_normalised(raw_trips):
    raw = raw_trips(
        {"trip_id": "1", "payment_type": "Credit Card", "company": "Taxicab Insurance Agency, LLC"},
        {"trip_id": "2", "payment_type": "Prcard", "company": "Taxicab Insurance Agency Llc"},
        {"trip_id": "3", "payment_type": "No Charge", "company": "3591 - 63480 Chuks Cab"},
        {"trip_id": "4", "payment_type": " ", "company": None},
    )
    rows = split_trips(raw, "2023-01")[0].orderBy("trip_id").collect()
    assert [(row.payment_type, row.company) for row in rows] == [
        ("credit_card", "TAXICAB INSURANCE AGENCY LLC"),
        ("prcard", "TAXICAB INSURANCE AGENCY LLC"),
        ("no_charge", "3591 63480 CHUKS CAB"),
        (None, None),
    ]


def test_stored_tables_match_the_schema(spark, raw_trips, tmp_path, monkeypatch):
    raw = raw_trips({"trip_id": "kept"}, {"trip_id": "rejected", "fare": "0"})
    monkeypatch.setattr(silver, "read_bronze_trips", lambda spark, month: raw)
    monkeypatch.setattr(silver, "SILVER_TRIPS", str(tmp_path / "trips"))
    monkeypatch.setattr(silver, "SILVER_REJECTED", str(tmp_path / "rejected"))
    silver.run(spark, "2023-01")

    def stored(table):
        path = tmp_path / table
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
        assert (detail.format, detail.partitionColumns) == ("delta", ["trip_month"])
        return dict(spark.read.format("delta").load(str(path)).dtypes)

    money = dict.fromkeys(
        ["fare_usd", "tips_usd", "tolls_usd", "extras_usd", "total_usd"], "decimal(10,2)"
    )
    places = [
        f"{end}_{axis}" for end in ("pickup", "dropoff") for axis in ("latitude", "longitude")
    ]
    assert stored("trips") == money | dict.fromkeys(places, "double") | {
        "trip_id": "string",
        "taxi_id": "string",
        "trip_start_at": "timestamp_ntz",
        "trip_end_at": "timestamp_ntz",
        "trip_date": "date",
        "trip_hour": "int",
        "trip_month": "string",
        "trip_seconds": "int",
        "trip_miles": "decimal(10,2)",
        "pickup_area_id": "int",
        "dropoff_area_id": "int",
        "pickup_census_tract": "string",
        "dropoff_census_tract": "string",
        "payment_type": "string",
        "company": "string",
        "is_zero_distance": "boolean",
        "is_total_mismatch": "boolean",
        "is_implausible_speed": "boolean",
    }
    # Rejected trips keep the source columns, as text.
    assert stored("rejected") == dict.fromkeys(TRIP_COLUMNS, "string") | {
        "reject_reasons": "array<string>",
        "trip_month": "string",
    }
