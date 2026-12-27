"""Gold: the three tables used by the BI team."""

from decimal import Decimal

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from taxi_pipeline.lake import read_csv, read_month, replace_month
from taxi_pipeline.settings import GOLD, SILVER_TRIPS, ZONES_KEY

UNKNOWN_ZONE = "Unknown or outside Chicago"


def money(value: Column) -> Column:
    return value.cast("decimal(14,2)")


def total(name: str) -> Column:
    """Sum where a missing amount counts as 0."""
    return money(F.coalesce(F.sum(name), F.lit(0)))


def daily_revenue(trips: DataFrame) -> DataFrame:
    return trips.groupBy("trip_month", "trip_date").agg(
        F.count("*").alias("trips"),
        total("total_usd").alias("revenue_usd"),
        total("fare_usd").alias("fare_usd"),
        total("tips_usd").alias("tips_usd"),
        total("tolls_usd").alias("tolls_usd"),
        total("extras_usd").alias("extras_usd"),
        money(F.avg("total_usd")).alias("avg_revenue_usd"),
    )


def trip_duration(trips: DataFrame) -> DataFrame:
    """Implausible speeds are left out of durations and miles, zero distances out of miles only."""
    is_timed = ~F.col("is_implausible_speed")
    seconds = F.when(is_timed, F.col("trip_seconds"))
    miles = F.when(is_timed & ~F.col("is_zero_distance"), F.col("trip_miles"))
    return trips.groupBy("trip_month", "trip_date", "trip_hour").agg(
        F.count("*").alias("trips"),
        F.count(seconds).alias("timed_trips"),
        F.coalesce(F.sum(seconds), F.lit(0)).alias("total_seconds"),
        money(F.avg(seconds)).alias("avg_seconds"),
        money(F.median(seconds)).alias("median_seconds"),
        money(F.avg(miles)).alias("avg_miles"),
    )


def top_pickup_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Trips without a known pickup zone form one row, which has no rank."""
    by_zone = (
        trips.join(F.broadcast(zones), trips.pickup_area_id == zones.area_id, "left")
        .groupBy("trip_month", "area_id", "zone_name")
        .agg(F.count("*").alias("trips"), total("total_usd").alias("revenue_usd"))
    )
    is_known = F.col("area_id").isNotNull()
    most_trips_first = Window.partitionBy("trip_month", is_known).orderBy(F.desc("trips"))
    return by_zone.select(
        "trip_month",
        F.col("area_id").alias("pickup_area_id"),
        F.coalesce("zone_name", F.lit(UNKNOWN_ZONE)).alias("zone_name"),
        "trips",
        "revenue_usd",
        F.when(is_known, F.rank().over(most_trips_first)).alias("trips_rank"),
    )


def read_zones(spark: SparkSession) -> DataFrame:
    return read_csv(spark, ZONES_KEY, ["area_numbe", "community"]).select(
        F.col("area_numbe").cast("int").alias("area_id"), F.col("community").alias("zone_name")
    )


def check_totals(name: str, table: DataFrame, trips: int, revenue: Decimal) -> None:
    """A gold table must hold every silver trip once, and all the revenue if it has any."""
    expected = {"trips": trips, "revenue_usd": revenue}
    columns = [column for column in expected if column in table.columns]
    found = table.agg(*[F.sum(column).alias(column) for column in columns]).first().asDict()
    print(f"  {name}: {', '.join(f'{column} {value}' for column, value in found.items())}")
    if found != {column: expected[column] for column in columns}:
        raise ValueError(f"{name} has {found}, silver has {expected}")


def run(spark: SparkSession, month: str) -> None:
    trips = read_month(spark, SILVER_TRIPS, month)
    tables = {
        "daily_revenue": daily_revenue(trips),
        "trip_duration": trip_duration(trips),
        "top_pickup_zones": top_pickup_zones(trips, read_zones(spark)),
    }
    for name, table in tables.items():
        # A few hundred rows at most: one file per month is enough.
        replace_month(table.coalesce(1), f"{GOLD}/{name}", month)

    # Read back from storage, so the check covers what publish will read.
    silver_trips, silver_revenue = trips.agg(F.count("*"), total("total_usd")).first()
    print(f"{month} silver: {silver_trips} trips, ${silver_revenue}")
    for name in tables:
        stored = read_month(spark, f"{GOLD}/{name}", month)
        check_totals(name, stored, silver_trips, silver_revenue)
