"""Entry point for spark-submit: run_job.py <job> <month>."""

import argparse

from pyspark.sql import SparkSession

from taxi_pipeline import gold, publish, quality, silver

JOBS = {
    "silver": silver.run,
    "quality": quality.run,
    "gold": gold.run,
    "publish": publish.run,
}

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("job", choices=JOBS)
    parser.add_argument("month", help="YYYY-MM")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"{args.job} {args.month}").getOrCreate()
    try:
        JOBS[args.job](spark, args.month)
    finally:
        spark.stop()
