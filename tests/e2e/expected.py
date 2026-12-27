"""Gold recomputed from the sample in plain Python.

It shares no code with the pipeline on purpose, so a mistake there can't hide here.
Every value is text, to compare exactly.
"""

import csv
import statistics
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path


def money(value) -> str:
    return str(Decimal(value).quantize(Decimal("0.01"), ROUND_HALF_UP))


def average(values: list) -> str | None:
    return money(Decimal(sum(values)) / len(values)) if values else None


def read_csv(path: Path) -> list[dict]:
    with path.open(newline="") as file:
        return list(csv.DictReader(file))


def expected_gold(fixtures: Path) -> dict[str, set[tuple]]:
    days, hours, zones = defaultdict(list), defaultdict(list), defaultdict(list)
    for file in sorted((fixtures / "trips").glob("*.csv")):
        for trip in read_csv(file):
            seconds = int(trip["trip_seconds"] or 0)
            is_rejected = (
                trip["trip_end_timestamp"] < trip["trip_start_timestamp"]
                or not 0 < seconds <= 14400
                or Decimal(trip["fare"] or 0) <= 0
                or not trip["trip_total"]
            )
            if is_rejected:
                continue
            start = trip["trip_start_timestamp"]
            month, day, hour = start[:7], start[:10], str(int(start[11:13]))
            miles = Decimal(trip["trip_miles"])
            is_too_fast = miles * 3600 > 100 * seconds
            days[month, day].append(
                [
                    Decimal(trip[name] or 0)
                    for name in ("trip_total", "fare", "tips", "tolls", "extras")
                ]
            )
            hours[month, day, hour].append(
                (None if is_too_fast else seconds, None if is_too_fast or miles == 0 else miles)
            )
            zones[month, trip["pickup_community_area"] or None].append(Decimal(trip["trip_total"]))

    names = {
        row["area_numbe"]: row["community"] for row in read_csv(fixtures / "community_areas.csv")
    }
    gold = {"daily_revenue": set(), "trip_duration": set(), "top_pickup_zones": set()}
    for key, amounts in days.items():
        sums = [sum(column) for column in zip(*amounts, strict=True)]
        gold["daily_revenue"].add(
            (*key, str(len(amounts)), *map(money, sums), money(sums[0] / len(amounts)))
        )
    for key, trips in hours.items():
        seconds = [Decimal(value) for value, _ in trips if value is not None]
        miles = [value for _, value in trips if value is not None]
        median = money(statistics.median(seconds)) if seconds else None
        counts = (str(len(trips)), str(len(seconds)), str(sum(seconds)))
        gold["trip_duration"].add((*key, *counts, average(seconds), median, average(miles)))
    for (month, area), totals in zones.items():
        busier = [
            1
            for (other_month, other), other_totals in zones.items()
            if other_month == month and other and len(other_totals) > len(totals)
        ]
        name = names[area] if area else "Unknown or outside Chicago"
        rank = str(1 + len(busier)) if area else None
        gold["top_pickup_zones"].add(
            (month, area, name, str(len(totals)), money(sum(totals)), rank)
        )
    return gold
