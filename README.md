# Chicago Taxi pipeline

Work in progress. This page covers the download, the queries and the tests for now.

## Data

Trips from January to March 2023, from the City of Chicago's [Taxi Trips](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew) dataset, and its list of 77 community areas.

## Download one month

Start the stack:

```bash
docker compose up -d --wait
```

Download January to the bronze layer, without running the rest of the pipeline:

```bash
docker compose exec airflow-scheduler python -m taxi_pipeline.ingest 2023-01
```

The other months are `2023-02` and `2023-03`. The number of trips of each day is checked against the API, and any difference is an error.

## Query the results

The three gold tables are in the `gold` database in Postgres, once the pipeline has run for the month. These commands use `bi`, a read-only user. Each query covers January 2023: change `trip_month` for another month.

You can also connect any SQL client to `localhost:5432`, with database `gold`, user `bi` and password `bi`. This login is for local use only.

### Revenue per day

```bash
docker compose exec postgres psql -U bi -d gold -P pager=off -f /queries/revenue_per_day.sql
```

```sql
-- Revenue per day in January 2023.
SELECT trip_date, trips, revenue_usd, avg_revenue_usd
FROM daily_revenue
WHERE trip_month = '2023-01'
ORDER BY trip_date;
```

### Average trip duration by hour of the day

```bash
docker compose exec postgres psql -U bi -d gold -P pager=off -f /queries/average_duration.sql
```

```sql
-- Average trip duration by hour of the day in January 2023, in Chicago local time.
-- Total seconds over timed trips: an average of hourly averages would ignore how busy each hour is.
SELECT
    trip_hour,
    sum(timed_trips) AS timed_trips,
    round(sum(total_seconds) / nullif(sum(timed_trips), 0) / 60, 1) AS avg_minutes
FROM trip_duration
WHERE trip_month = '2023-01'
GROUP BY trip_hour
ORDER BY trip_hour;
```

### Top 10 pickup zones

```bash
docker compose exec postgres psql -U bi -d gold -P pager=off -f /queries/top_pickup_zones.sql
```

```sql
-- The 10 busiest pickup zones in January 2023.
SELECT trips_rank, zone_name, trips, revenue_usd
FROM top_pickup_zones
WHERE trip_month = '2023-01' AND trips_rank <= 10
ORDER BY trips_rank;
```

## Offline mode

This uses the small sample in `tests/fixtures` instead of the API. It is a separate Compose project with its own volumes, so it never touches the real data. Stop the main stack first, because both use the same ports and a lot of memory:

```bash
docker compose down
```

```bash
docker compose --env-file config/offline.env up -d --wait
```

Every other command for this stack needs the same `--env-file` option. Stop it before going back to the main stack:

```bash
docker compose --env-file config/offline.env down
```

## End-to-end test

It runs the three months on the sample and compares Postgres with totals computed separately. It has its own Compose project, so deleting its volumes never touches other data. Stop the other stacks first.

Delete what an earlier test may have left. The test refuses to run on a stack that was already used:

```bash
docker compose --env-file config/e2e.env down -v
```

```bash
docker compose --env-file config/e2e.env up -d --wait
```

```bash
docker compose --env-file config/e2e.env exec airflow-api-server pytest -s tests/e2e
```

Then delete the test stack:

```bash
docker compose --env-file config/e2e.env down -v
```
