from datetime import date
from decimal import Decimal

import pytest

from taxi_pipeline import gold
from taxi_pipeline.silver import split_trips


@pytest.fixture(scope="module")
def trips(raw_trips):
    raw = raw_trips(
        # 08:00, zone 8: 600 s and 5 miles, then 1200 s and 10 miles.
        {"trip_id": "1", "trip_total": "12", "tips": "2"},
        {
            "trip_id": "2",
            "trip_seconds": "1200",
            "trip_miles": "10",
            "trip_total": "13",
            "tips": None,
        },
        # Counts for the duration, not for the miles.
        {"trip_id": "3", "trip_seconds": "3000", "trip_miles": "0", "pickup_community_area": "32"},
        # Counts for neither.
        {"trip_id": "4", "trip_miles": "500", "pickup_community_area": None},
        # Alone in its hour, and impossible: that hour has no average. Zone 999 doesn't exist.
        {
            "trip_id": "5",
            "trip_start_timestamp": "2023-01-11T23:00:00.000",
            "trip_end_timestamp": "2023-01-11T23:15:00.000",
            "trip_miles": "500",
            "pickup_community_area": "999",
        },
    )
    return split_trips(raw, "2023-01")[0].cache()


def test_daily_revenue(trips):
    rows = gold.daily_revenue(trips).orderBy("trip_date").collect()
    assert [(row.trip_date, row.trips, row.revenue_usd, row.tips_usd) for row in rows] == [
        (date(2023, 1, 10), 4, Decimal("49.00"), Decimal("6.00")),
        (date(2023, 1, 11), 1, Decimal("12.00"), Decimal("2.00")),
    ]
    assert rows[0].fare_usd == Decimal("40.00")
    assert rows[0].avg_revenue_usd == Decimal("12.25")


def test_trip_duration(trips):
    rows = gold.trip_duration(trips).orderBy("trip_date", "trip_hour").collect()
    assert [tuple(row)[1:] for row in rows] == [
        # 4800 s over 3 timed trips, and 15 miles over 2.
        (
            date(2023, 1, 10),
            8,
            4,
            3,
            4800,
            Decimal("1600.00"),
            Decimal("1200.00"),
            Decimal("7.50"),
        ),
        (date(2023, 1, 11), 23, 1, 0, 0, None, None, None),
    ]


def test_top_pickup_zones(spark, trips):
    zones = spark.createDataFrame(
        [(8, "NEAR NORTH SIDE"), (32, "LOOP"), (76, "OHARE")], "area_id int, zone_name string"
    )
    rows = gold.top_pickup_zones(trips, zones).orderBy("trips_rank").collect()
    assert [(row.pickup_area_id, row.zone_name, row.trips, row.trips_rank) for row in rows] == [
        (None, gold.UNKNOWN_ZONE, 2, None),
        (8, "NEAR NORTH SIDE", 2, 1),
        (32, "LOOP", 1, 2),
    ]
    assert sum(row.revenue_usd for row in rows) == Decimal("61.00")
