"""Bronze: copy the source files to the lake without changing a byte.

`python -m taxi_pipeline.ingest 2023-01` runs only this step.
"""

import argparse
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3

from taxi_pipeline.settings import BUCKET, MONTHS, S3_ENDPOINT, ZONES_KEY, bronze_trips_prefix
from taxi_pipeline.sources import ChicagoApi, Sample, configured_source, count_rows

ZONE_COUNT = 77
# The API is slow to answer, so a few days are downloaded at the same time.
PARALLEL_DAYS = 4

log = logging.getLogger(__name__)


def page_key(day: str, page: int) -> str:
    suffix = "" if page == 1 else f"-page{page}"
    return f"{bronze_trips_prefix(day[:7])}{day}{suffix}.csv"


def ingest_day(s3, source: ChicagoApi | Sample, day: str) -> tuple[int, set[str]]:
    """Copy one day and return its number of trips and its files. A wrong count is an error."""
    expected = source.count_trips(day)
    pages = source.trip_pages(day)
    found = sum(map(count_rows, pages))
    if found != expected:
        raise ValueError(f"{day}: expected {expected} trips, found {found}.")
    files = {page_key(day, number): content for number, content in enumerate(pages, start=1)}
    for key, content in files.items():
        s3.put_object(Bucket=BUCKET, Key=key, Body=content)
    log.info("%s: %d trips", day, found)
    return found, set(files)


def ingest_month(month: str, source: ChicagoApi | Sample | None = None) -> None:
    source = source or configured_source()
    log.info("%s: reading from %s", month, type(source).__name__)
    days = source.days(month)
    if not days:
        raise ValueError(f"The source has no trips for {month}.")

    zones = source.zones()
    if count_rows(zones) != ZONE_COUNT:
        raise ValueError(f"Expected {ZONE_COUNT} community areas, found {count_rows(zones)}.")
    s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, region_name="us-east-1")
    s3.put_object(Bucket=BUCKET, Key=ZONES_KEY, Body=zones)

    total, keys = 0, set()
    with ThreadPoolExecutor(PARALLEL_DAYS) as pool:
        futures = [pool.submit(ingest_day, s3, source, day) for day in days]
        try:
            for future in as_completed(futures):
                trips, day_keys = future.result()
                total += trips
                keys |= day_keys
        except BaseException:
            pool.shutdown(wait=False, cancel_futures=True)
            raise

    # Only once the month is complete: a rerun must leave exactly this month's files.
    prefix = bronze_trips_prefix(month)
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for item in page.get("Contents", []):
            if item["Key"] not in keys:
                s3.delete_object(Bucket=BUCKET, Key=item["Key"])

    usual = source.monthly_totals.get(month, total)
    if total != usual:
        log.warning("%s: %d trips, but there were %d on 2026-12-26.", month, total, usual)
    log.info("%s: %d trips in %d files", month, total, len(keys))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Download one month to bronze.")
    parser.add_argument("month", choices=MONTHS)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ingest_month(parser.parse_args().month)
