"""Where the raw files come from: the city's API, or the sample for offline mode."""

import csv
import io
import json
import logging
import os
import time
from calendar import monthrange
from datetime import date, timedelta
from pathlib import Path

import requests

from taxi_pipeline.settings import API_URL, EXPECTED_TRIPS, SAMPLE_DIR

TRIPS = "wrvz-psew"
ZONES = "igwz-8jzy"

log = logging.getLogger(__name__)


def count_rows(content: bytes) -> int:
    return sum(1 for _ in csv.DictReader(io.StringIO(content.decode("utf-8"), newline="")))


class ChicagoApi:
    """Chicago Open Data. Small requests, because wide ones time out."""

    monthly_totals = EXPECTED_TRIPS

    def __init__(
        self,
        url: str = API_URL,
        page_size: int = 50_000,
        attempts: int = 5,
        first_delay: float = 2,
        timeout: tuple[float, float] = (10, 120),
    ):
        self.url = url
        self.page_size = page_size
        self.attempts = attempts
        self.first_delay = first_delay
        self.timeout = timeout

    def get(self, path: str, params: dict) -> bytes:
        """Return the body. Temporary errors are retried, and the delay doubles each time."""
        for attempt in range(1, self.attempts + 1):
            try:
                response = requests.get(f"{self.url}/{path}", params=params, timeout=self.timeout)
                if response.status_code != 429 and response.status_code < 500:
                    response.raise_for_status()
                    return response.content
                problem = f"HTTP {response.status_code}"
            except (
                requests.ConnectionError,
                requests.Timeout,
                requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ContentDecodingError,
            ) as error:
                problem = repr(error)
            if attempt < self.attempts:
                delay = self.first_delay * 2 ** (attempt - 1)
                log.warning("%s: %s. Next try in %s s.", path, problem, delay)
                time.sleep(delay)
        raise RuntimeError(f"{path} {params}: no answer after {self.attempts} tries. {problem}")

    def days(self, month: str) -> list[str]:
        year, number = map(int, month.split("-"))
        return [f"{month}-{day:02}" for day in range(1, monthrange(year, number)[1] + 1)]

    def count_trips(self, day: str) -> int:
        params = {"$select": "count(*) AS trips", "$where": self.starts_on(day)}
        return int(json.loads(self.get(f"{TRIPS}.json", params))[0]["trips"])

    def trip_pages(self, day: str) -> list[bytes]:
        """Return the CSV pages of a day. The last one is the first that is not full."""
        pages = []
        while True:
            params = {
                "$where": self.starts_on(day),
                "$order": "trip_id",
                "$limit": self.page_size,
                "$offset": len(pages) * self.page_size,
            }
            page = self.get(f"{TRIPS}.csv", params)
            rows = count_rows(page)
            if rows or not pages:
                pages.append(page)
            if rows < self.page_size:
                return pages

    def zones(self) -> bytes:
        params = {"$select": "area_numbe,community", "$limit": 1000}
        return self.get(f"{ZONES}.csv", params)

    @staticmethod
    def starts_on(day: str) -> str:
        next_day = date.fromisoformat(day) + timedelta(days=1)
        return (
            f"trip_start_timestamp >= '{day}T00:00:00' "
            f"AND trip_start_timestamp < '{next_day}T00:00:00'"
        )


class Sample:
    """Committed files. The manifest replaces the live counts."""

    monthly_totals: dict[str, int] = {}

    def __init__(self, folder: Path = SAMPLE_DIR):
        self.folder = folder
        self.manifest = json.loads((folder / "manifest.json").read_text())

    def days(self, month: str) -> list[str]:
        return [day for day in self.manifest if day.startswith(month)]

    def count_trips(self, day: str) -> int:
        return self.manifest[day]

    def trip_pages(self, day: str) -> list[bytes]:
        return [(self.folder / "trips" / f"{day}.csv").read_bytes()]

    def zones(self) -> bytes:
        return (self.folder / "community_areas.csv").read_bytes()


def configured_source() -> ChicagoApi | Sample:
    name = os.environ.get("TRIPS_SOURCE", "api")
    sources = {"api": ChicagoApi, "sample": Sample}
    if name not in sources:
        raise ValueError(f"TRIPS_SOURCE is '{name}'. Use one of: {', '.join(sources)}.")
    return sources[name]()
