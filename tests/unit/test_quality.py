from decimal import Decimal

import pytest

from taxi_pipeline.quality import QualityError, check_counts, summarise_rejects
from taxi_pipeline.silver import split_trips


def test_exactly_ten_percent_rejected_passes():
    check_counts(bronze=100, duplicates=0, kept=90, distinct_kept=90, rejected=10)


@pytest.mark.parametrize(
    ("counts", "message"),
    [
        ((100, 0, 89, 89, 11), "11 of 100 trips rejected"),
        ((100, 1, 90, 90, 10), "100 bronze rows"),
        ((100, 0, 95, 94, 5), "not unique"),
    ],
)
def test_bad_months_are_stopped(counts, message):
    with pytest.raises(QualityError, match=message):
        check_counts(*counts)


def test_rejects_count_under_each_reason_but_once_in_the_total(raw_trips):
    raw = raw_trips(
        {"trip_id": "1", "trip_seconds": "0", "trip_total": "10.50"},
        {"trip_id": "2", "trip_seconds": "0", "fare": "0", "trip_total": "4"},
        {"trip_id": "3", "trip_total": None},
        {"trip_id": "4"},
    )
    by_reason, total = summarise_rejects(split_trips(raw, "2023-01")[1])
    assert [tuple(row) for row in by_reason] == [
        ("BAD_DURATION", 2, Decimal("14.50")),
        ("BAD_FARE", 1, Decimal("4.00")),
        ("MISSING_TOTAL", 1, Decimal("0.00")),
    ]
    assert tuple(total) == (3, Decimal("14.50"))
