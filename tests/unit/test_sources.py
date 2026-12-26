"""The API client against a local stub server. The city's API is never called."""

import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from taxi_pipeline.sources import ChicagoApi, Sample, configured_source, count_rows

HEADER = '"trip_id","trip_start_timestamp"\n'
DAY = "2023-01-10"


@pytest.fixture
def stub():
    """An API with trips in no particular order, and a list of failures to play first."""

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            url = urlparse(self.path)
            query = {name: values[0] for name, values in parse_qs(url.query).items()}
            server.requests.append((url.path, query))
            failure = server.failures.pop(0) if server.failures else None
            if failure == "timeout":
                time.sleep(0.6)
                return
            if isinstance(failure, int):
                self.send_response(failure)
                self.end_headers()
                return
            body = self.answer(url.path, query)
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body[:-5] if failure == "cut" else body)

        def answer(self, path, query):
            if path.startswith("/igwz-8jzy"):
                return b'"area_numbe","community"\n"1","ROGERS PARK"\n'
            start, end = re.findall(r"'([^']+)'", query["$where"])
            trips = [trip for trip in server.trips if start <= trip[1] < end]
            if path.endswith(".json"):
                return json.dumps([{"trips": str(len(trips))}]).encode()
            if query.get("$order") == "trip_id":
                trips.sort()
            first = int(query["$offset"])
            page = trips[first : first + int(query["$limit"])]
            return (HEADER + "".join(f'"{trip}","{at}"\n' for trip, at in page)).encode()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.requests, server.failures, server.trips = [], [], []
    server.url = f"http://127.0.0.1:{server.server_port}"
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}).start()
    yield server
    server.shutdown()
    server.server_close()


def client(stub, **options) -> ChicagoApi:
    return ChicagoApi(stub.url, **{"first_delay": 0, "timeout": (1, 0.3)} | options)


def add_trips(stub, number):
    stub.trips = [(f"trip{n:03}", f"{DAY}T{n % 24:02}:00:00.000") for n in reversed(range(number))]
    # The days before and after must never appear.
    stub.trips += [("before", "2023-01-09T23:45:00.000"), ("after", "2023-01-11T00:00:00.000")]


@pytest.mark.parametrize(
    ("trips", "rows_per_page"), [(25, [10, 10, 5]), (20, [10, 10]), (3, [3]), (0, [0])]
)
def test_pages_hold_every_trip_once(stub, trips, rows_per_page):
    add_trips(stub, trips)
    api = client(stub, page_size=10)

    pages = api.trip_pages(DAY)

    assert [count_rows(page) for page in pages] == rows_per_page
    assert all(page.decode().startswith(HEADER) for page in pages)
    ids = [line.split('"')[1] for page in pages for line in page.decode().splitlines()[1:]]
    assert ids == [f"trip{n:03}" for n in range(trips)]
    assert api.count_trips(DAY) == trips


@pytest.mark.parametrize("failure", [429, 500, 503, "timeout", "cut"])
def test_temporary_errors_are_retried(stub, failure):
    add_trips(stub, 3)
    stub.failures = [failure, failure]
    assert count_rows(client(stub).trip_pages(DAY)[0]) == 3
    assert len(stub.requests) == 3


def test_counts_are_retried_too(stub):
    add_trips(stub, 3)
    stub.failures = [503]
    assert client(stub).count_trips(DAY) == 3


def test_delay_grows_and_retries_stop(stub, monkeypatch):
    delays = []
    monkeypatch.setattr("taxi_pipeline.sources.time.sleep", delays.append)
    stub.failures = [503] * 10
    with pytest.raises(RuntimeError, match="no answer after 5 tries. HTTP 503"):
        client(stub, first_delay=2).count_trips(DAY)
    assert delays == [2, 4, 8, 16]
    assert len(stub.requests) == 5


def test_a_wrong_request_is_not_retried(stub):
    stub.failures = [400]
    with pytest.raises(requests.HTTPError):
        client(stub).count_trips(DAY)
    assert len(stub.requests) == 1


def test_zones_ask_for_two_columns(stub):
    assert count_rows(client(stub).zones()) == 1
    assert stub.requests[0][1]["$select"] == "area_numbe,community"


def test_every_day_of_the_month_is_requested():
    api = ChicagoApi()
    assert [len(api.days(month)) for month in ("2023-01", "2023-02", "2023-03")] == [31, 28, 31]
    assert (api.days("2023-02")[0], api.days("2023-02")[-1]) == ("2023-02-01", "2023-02-28")


@pytest.mark.parametrize(("name", "expected"), [(None, ChicagoApi), ("sample", Sample)])
def test_source_comes_from_the_environment(monkeypatch, tmp_path, name, expected):
    (tmp_path / "manifest.json").write_text("{}")
    monkeypatch.setattr(Sample.__init__, "__defaults__", (tmp_path,))
    monkeypatch.delenv("TRIPS_SOURCE", raising=False)
    if name:
        monkeypatch.setenv("TRIPS_SOURCE", name)
    assert isinstance(configured_source(), expected)


def test_unknown_source_is_refused(monkeypatch):
    monkeypatch.setenv("TRIPS_SOURCE", "smaple")
    with pytest.raises(ValueError, match="Use one of: api, sample"):
        configured_source()
