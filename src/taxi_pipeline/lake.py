"""Reads and writes shared by the Spark jobs."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_pipeline.settings import BUCKET, bronze_trips_prefix

TRIP_COLUMNS = [
    "trip_id",
    "taxi_id",
    "trip_start_timestamp",
    "trip_end_timestamp",
    "trip_seconds",
    "trip_miles",
    "pickup_census_tract",
    "dropoff_census_tract",
    "pickup_community_area",
    "dropoff_community_area",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
    "payment_type",
    "company",
    "pickup_centroid_latitude",
    "pickup_centroid_longitude",
    "pickup_centroid_location",
    "dropoff_centroid_latitude",
    "dropoff_centroid_longitude",
    "dropoff_centroid_location",
]


def read_csv(spark: SparkSession, key: str, columns: list[str]) -> DataFrame:
    """Read every column as text. A header that differs from `columns` is an error."""
    schema = ", ".join(f"{column} STRING" for column in columns)
    return spark.read.csv(
        f"s3a://{BUCKET}/{key}", schema=schema, header=True, enforceSchema=False, escape='"'
    )


def read_bronze_trips(spark: SparkSession, month: str) -> DataFrame:
    return read_csv(spark, bronze_trips_prefix(month), TRIP_COLUMNS)


def read_month(spark: SparkSession, path: str, month: str) -> DataFrame:
    return spark.read.format("delta").load(path).where(F.col("trip_month") == month)


def replace_month(df: DataFrame, path: str, month: str) -> None:
    """Replace one month in a single Delta commit. The other months are not touched."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("trip_month")
        .option("replaceWhere", f"trip_month = '{month}'")
        .save(path)
    )
