import csv
import json
import logging
from pathlib import Path

import pytest

from taxi_pipeline import ingest
from taxi_pipeline.lake import TRIP_COLUMNS
from taxi_pipeline.settings import MONTHS
from taxi_pipeline.sources import ChicagoApi, Sample, count_rows

FIXTURES = Path(__file__).parents[1] / "fixtures"
JANUARY = "bronze/trips/year=2023/month=01/"
OLD = f"{JANUARY}2023-01-31.csv"
OTHER_MONTH = "bronze/trips/year=2023/month=02/2023-02-14.csv"


class FakeS3:
    def __init__(self):
        self.objects = {OLD: b"old", OTHER_MONTH: b"february"}

    def put_object(self, Bucket, Key, Body):
        self.objects[Key] = Body

    def delete_object(self, Bucket, Key):
        del self.objects[Key]

    def get_paginator(self, _):
        return self

    def paginate(self, Bucket, Prefix):
        return [
            {"Contents": [{"Key": key} for key in list(self.objects) if key.startswith(Prefix)]}
        ]


class FakeSource:
    """Two days, the second one on two pages."""

    monthly_totals = {"2023-01": 3}

    def __init__(self, counts=(1, 2), zones=77):
        self.counts = dict(zip(["2023-01-01", "2023-01-02"], counts, strict=True))
        self.zone_count = zones

    def days(self, month):
        return list(self.counts)

    def count_trips(self, day):
        return self.counts[day]

    def trip_pages(self, day):
        return [b"id\na\n"] if day == "2023-01-01" else [b"id\nb\n", b"id\nc\n"]

    def zones(self):
        return b"id\n" + b"1\n" * self.zone_count


class OneTripApi(ChicagoApi):
    """The real API client, with canned answers: one trip for every day of the month."""

    monthly_totals = {}

    def get(self, path, params):
        if path.endswith(".json"):
            return b'[{"trips": "1"}]'
        return Sample(FIXTURES).zones() if "igwz" in path else b"trip_id\nfrom-api\n"


@pytest.fixture
def s3(monkeypatch):
    fake = FakeS3()
    monkeypatch.setattr(ingest.boto3, "client", lambda *args, **kwargs: fake)
    return fake


def test_sample_matches_its_manifest_and_stays_small():
    sample = Sample(FIXTURES)
    days = [day for month in MONTHS for day in sample.days(month)]
    files = {day: sample.trip_pages(day)[0] for day in days}
    assert {day: count_rows(content) for day, content in files.items()} == json.loads(
        (FIXTURES / "manifest.json").read_text()
    )
    assert sum(map(len, files.values())) < 1_000_000
    for content in files.values():
        assert next(csv.reader([content.decode().splitlines()[0]])) == TRIP_COLUMNS


def test_rerun_keeps_exact_bytes_and_removes_only_old_files_of_the_month(s3):
    ingest.ingest_month("2023-01", Sample(FIXTURES))
    first = dict(s3.objects)
    ingest.ingest_month("2023-01", Sample(FIXTURES))

    assert s3.objects == first
    assert OLD not in s3.objects
    assert s3.objects[OTHER_MONTH] == b"february"
    source = (FIXTURES / "trips" / "2023-01-10.csv").read_bytes()
    assert s3.objects[f"{JANUARY}2023-01-10.csv"] == source
    zones = s3.objects["bronze/community_areas/community_areas.csv"]
    assert count_rows(zones) == 77
    assert zones.splitlines()[0] == b'"area_numbe","community"'


def test_changing_source_replaces_every_file_of_the_month(s3):
    def january():
        return {key: body for key, body in s3.objects.items() if key.startswith(JANUARY)}

    ingest.ingest_month("2023-01", Sample(FIXTURES))
    sample = january()
    assert len(sample) == 3

    ingest.ingest_month("2023-01", OneTripApi())
    assert january() == {
        f"{JANUARY}2023-01-{day:02}.csv": b"trip_id\nfrom-api\n" for day in range(1, 32)
    }

    ingest.ingest_month("2023-01", Sample(FIXTURES))
    assert january() == sample


def test_each_page_is_its_own_file(s3):
    ingest.ingest_month("2023-01", FakeSource())
    trips = {key: body for key, body in s3.objects.items() if key.startswith(JANUARY)}
    assert trips == {
        f"{JANUARY}2023-01-01.csv": b"id\na\n",
        f"{JANUARY}2023-01-02.csv": b"id\nb\n",
        f"{JANUARY}2023-01-02-page2.csv": b"id\nc\n",
    }


def test_wrong_day_count_fails_the_month(s3):
    with pytest.raises(ValueError, match="2023-01-02: expected 5 trips, found 2"):
        ingest.ingest_month("2023-01", FakeSource(counts=(1, 5)))
    assert f"{JANUARY}2023-01-02.csv" not in s3.objects
    assert OLD in s3.objects


def test_missing_count_fails_the_month(s3, monkeypatch):
    def no_answer(self, day):
        raise RuntimeError("no answer")

    monkeypatch.setattr(FakeSource, "count_trips", no_answer)
    with pytest.raises(RuntimeError, match="no answer"):
        ingest.ingest_month("2023-01", FakeSource())


def test_wrong_zone_count_fails_the_month(s3):
    with pytest.raises(ValueError, match="Expected 77 community areas, found 76"):
        ingest.ingest_month("2023-01", FakeSource(zones=76))


@pytest.mark.parametrize(("usual", "warnings"), [(3, 0), (4, 1)])
def test_different_monthly_total_is_only_a_warning(s3, caplog, usual, warnings):
    source = FakeSource()
    source.monthly_totals = {"2023-01": usual}
    ingest.ingest_month("2023-01", source)
    found = [record for record in caplog.records if record.levelno == logging.WARNING]
    assert len(found) == warnings
