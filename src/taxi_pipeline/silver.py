"""Silver: one typed, clean row per trip. Unusable trips go to a rejects table."""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from taxi_pipeline.lake import read_bronze_trips, replace_month
from taxi_pipeline.settings import SILVER_REJECTED, SILVER_TRIPS

MAX_SECONDS = 4 * 3600
MAX_MPH = 100
MONEY = "decimal(10,2)"
MAX_TOTAL_GAP = 0.01


def text(name: str) -> Column:
    """Trimmed text, with empty text as null."""
    return F.nullif(F.trim(F.col(name)), F.lit(""))


def parse(name: str, data_type: str) -> Column:
    """Typed value, or null when the text can't be parsed."""
    return text(name).try_cast(data_type)


def deduplicate(raw: DataFrame) -> DataFrame:
    """Keep one row per trip_id: latest end, then highest total, then lowest row hash.

    The hash makes the choice independent of read order. Rows without a trip_id are
    all kept, so that each one reaches the rejects table.
    """
    row_hash = F.sha2(F.to_json(F.struct(*raw.columns)), 256)
    best_first = Window.partitionBy(text("trip_id")).orderBy(
        parse("trip_end_timestamp", "timestamp_ntz").desc_nulls_last(),
        parse("trip_total", MONEY).desc_nulls_last(),
        row_hash,
    )
    return (
        raw.withColumn("_position", F.row_number().over(best_first))
        .where((F.col("_position") == 1) | text("trip_id").isNull())
        .drop("_position")
    )


def normalise_payment_type(name: str) -> Column:
    return F.regexp_replace(F.lower(text(name)), r"\s+", "_")


def normalise_company(name: str) -> Column:
    """Upper case, no punctuation, single spaces."""
    without_punctuation = F.regexp_replace(F.upper(text(name)), r"[^\p{L}\p{N}\s]", "")
    return F.trim(F.regexp_replace(without_punctuation, r"\s+", " "))


def add_typed_columns(raw: DataFrame) -> DataFrame:
    """Return the typed columns, plus the original row in a `raw` struct."""
    miles = parse("trip_miles", "decimal(10,2)")
    typed = raw.select(
        F.struct(*raw.columns).alias("raw"),
        text("trip_id").alias("trip_id"),
        text("taxi_id").alias("taxi_id"),
        parse("trip_start_timestamp", "timestamp_ntz").alias("trip_start_at"),
        parse("trip_end_timestamp", "timestamp_ntz").alias("trip_end_at"),
        parse("trip_seconds", "int").alias("trip_seconds"),
        F.when(miles >= 0, miles).alias("trip_miles"),
        parse("pickup_community_area", "int").alias("pickup_area_id"),
        parse("dropoff_community_area", "int").alias("dropoff_area_id"),
        text("pickup_census_tract").alias("pickup_census_tract"),
        text("dropoff_census_tract").alias("dropoff_census_tract"),
        parse("fare", MONEY).alias("fare_usd"),
        parse("tips", MONEY).alias("tips_usd"),
        parse("tolls", MONEY).alias("tolls_usd"),
        parse("extras", MONEY).alias("extras_usd"),
        parse("trip_total", MONEY).alias("total_usd"),
        normalise_payment_type("payment_type").alias("payment_type"),
        normalise_company("company").alias("company"),
        parse("pickup_centroid_latitude", "double").alias("pickup_latitude"),
        parse("pickup_centroid_longitude", "double").alias("pickup_longitude"),
        parse("dropoff_centroid_latitude", "double").alias("dropoff_latitude"),
        parse("dropoff_centroid_longitude", "double").alias("dropoff_longitude"),
    )
    return typed.withColumns(
        {
            "trip_date": F.to_date("trip_start_at"),
            "trip_hour": F.hour("trip_start_at"),
            "trip_month": F.date_format("trip_start_at", "yyyy-MM"),
        }
    )


def add_reject_reasons(trips: DataFrame) -> DataFrame:
    """Hard rules: a trip with at least one reason is rejected."""
    missing_key = (
        F.col("trip_id").isNull()
        | F.col("taxi_id").isNull()
        | F.col("trip_start_at").isNull()
        | F.col("trip_end_at").isNull()
    )
    seconds, fare = F.col("trip_seconds"), F.col("fare_usd")
    rules = {
        "MISSING_KEY": missing_key,
        "END_BEFORE_START": F.col("trip_end_at") < F.col("trip_start_at"),
        "BAD_DURATION": seconds.isNull() | (seconds <= 0) | (seconds > MAX_SECONDS),
        "BAD_FARE": fare.isNull() | (fare <= 0),
        "MISSING_TOTAL": F.col("total_usd").isNull(),
    }
    reasons = [F.when(broken, F.lit(code)) for code, broken in rules.items()]
    return trips.withColumn("reject_reasons", F.array_compact(F.array(*reasons)))


def add_flags(trips: DataFrame) -> DataFrame:
    """Soft rules: the trip is kept, and gold decides where it counts."""
    miles, seconds = F.col("trip_miles"), F.col("trip_seconds")
    amounts = ["fare_usd", "tips_usd", "tolls_usd", "extras_usd"]
    parts = sum(F.coalesce(name, F.lit(0).cast(MONEY)) for name in amounts)
    total_gap = F.abs(F.col("total_usd") - parts)
    return trips.withColumns(
        {
            "is_zero_distance": F.coalesce(miles == 0, F.lit(False)),
            "is_total_mismatch": total_gap > F.lit(MAX_TOTAL_GAP).cast(MONEY),
            "is_implausible_speed": F.coalesce(miles * 3600 > seconds * MAX_MPH, F.lit(False)),
        }
    )


def split_trips(raw: DataFrame, month: str) -> tuple[DataFrame, DataFrame]:
    """Return the kept trips and the rejected ones, which keep their original values."""
    checked = add_reject_reasons(add_typed_columns(deduplicate(raw)))
    is_kept = F.size("reject_reasons") == 0
    kept = add_flags(checked.where(is_kept).drop("raw", "reject_reasons"))
    rejected = checked.where(~is_kept).select(
        "raw.*", "reject_reasons", F.lit(month).alias("trip_month")
    )
    return kept, rejected


def run(spark: SparkSession, month: str) -> None:
    kept, rejected = split_trips(read_bronze_trips(spark, month), month)
    replace_month(kept, SILVER_TRIPS, month)
    replace_month(rejected, SILVER_REJECTED, month)
