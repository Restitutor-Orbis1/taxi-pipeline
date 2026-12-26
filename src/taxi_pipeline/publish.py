"""Copy one month of gold to Postgres, in one transaction for the three tables."""

import os
from decimal import Decimal

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession

from taxi_pipeline.lake import read_month
from taxi_pipeline.settings import GOLD

TABLES = ["daily_revenue", "trip_duration", "top_pickup_zones"]


def totals(columns: list[str], rows: list[tuple]) -> dict[str, int | Decimal]:
    """Sum of each numeric column. Counts and amounts are exact, so sums can be compared."""
    result = {}
    for position, column in enumerate(columns):
        values = [row[position] for row in rows if row[position] is not None]
        if values and isinstance(values[0], int | Decimal):
            result[column] = sum(values)
    return result


def replace_month(cursor, table: str, month: str, columns: list[str], rows: list[tuple]) -> None:
    """Replace the month in one table, then check what Postgres holds."""
    name = sql.Identifier(table)
    cursor.execute(sql.SQL("DELETE FROM {} WHERE trip_month = %s").format(name), [month])
    insert = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(
        name, sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    execute_values(cursor, insert, rows)

    expected = totals(columns, rows)
    sums = [sql.SQL("sum({})").format(sql.Identifier(column)) for column in expected]
    cursor.execute(
        sql.SQL("SELECT {} FROM {} WHERE trip_month = %s").format(
            sql.SQL(", ").join([sql.SQL("count(*)"), *sums]), name
        ),
        [month],
    )
    found = cursor.fetchone()
    if found != (len(rows), *expected.values()):
        raise ValueError(f"{table} {month}: Postgres has {found}, gold has {len(rows)}, {expected}")


def publish(connection, month: str, tables: dict[str, tuple[list[str], list[tuple]]]) -> None:
    """Commit the three tables together. Any error rolls all of them back."""
    with connection, connection.cursor() as cursor:
        for table, (columns, rows) in tables.items():
            replace_month(cursor, table, month, columns, rows)


def run(spark: SparkSession, month: str) -> None:
    tables = {}
    for name in TABLES:
        table = read_month(spark, f"{GOLD}/{name}", month)
        rows = [tuple(row) for row in table.collect()]
        if not rows:
            raise ValueError(f"Gold table {name} is empty for {month}.")
        tables[name] = (table.columns, rows)

    connection = psycopg2.connect(os.environ["GOLD_DATABASE_URL"])
    try:
        publish(connection, month, tables)
    finally:
        connection.close()
    for name, (_, rows) in tables.items():
        print(f"{month}: {len(rows)} rows published to {name}")
