"""Quality gate between silver and gold."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_pipeline.lake import read_bronze_trips, read_month
from taxi_pipeline.settings import SILVER_REJECTED, SILVER_TRIPS
from taxi_pipeline.silver import MONEY, parse, text

MAX_REJECTED_RATE = 0.10


class QualityError(Exception):
    """The month must not reach gold."""


def check_counts(
    bronze: int, duplicates: int, kept: int, distinct_kept: int, rejected: int
) -> None:
    if bronze != kept + rejected + duplicates:
        raise QualityError(
            f"{bronze} bronze rows, not {kept} kept + {rejected} rejected + {duplicates} duplicates"
        )
    if kept != distinct_kept:
        raise QualityError(f"trip_id is not unique: {kept} rows, {distinct_kept} distinct.")
    if rejected > MAX_REJECTED_RATE * bronze:
        raise QualityError(f"{rejected} of {bronze} trips rejected, over {MAX_REJECTED_RATE:.0%}.")


def summarise_rejects(rejected: DataFrame) -> tuple[list, tuple]:
    """Trips and revenue per reason, then overall. A trip counts once in the overall total."""
    revenue = F.coalesce(F.sum(parse("trip_total", MONEY)), F.lit(0).cast(MONEY)).alias("revenue")
    by_reason = (
        rejected.withColumn("reason", F.explode("reject_reasons"))
        .groupBy("reason")
        .agg(F.count("*").alias("trips"), revenue)
        .orderBy("reason")
        .collect()
    )
    return by_reason, rejected.agg(F.count("*"), revenue).first()


def run(spark: SparkSession, month: str) -> None:
    # Counted from bronze again, so the check doesn't rely on the silver job.
    trip_id = text("trip_id")
    bronze, with_id, distinct_ids = (
        read_bronze_trips(spark, month)
        .agg(F.count("*"), F.count(trip_id), F.count_distinct(trip_id))
        .first()
    )
    kept, distinct_kept = (
        read_month(spark, SILVER_TRIPS, month)
        .agg(F.count("*"), F.count_distinct("trip_id"))
        .first()
    )
    by_reason, (rejected, rejected_revenue) = summarise_rejects(
        read_month(spark, SILVER_REJECTED, month)
    )

    duplicates = with_id - distinct_ids
    print(f"{month}: {bronze} bronze = {kept} kept + {rejected} rejected + {duplicates} duplicates")
    for reason, trips, revenue in by_reason:
        print(f"  {reason}: {trips} trips, ${revenue}")
    print(f"  Total rejected: {rejected} trips, ${rejected_revenue}")
    check_counts(bronze, duplicates, kept, distinct_kept, rejected)
