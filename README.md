# Chicago Taxi pipeline

Work in progress. This page covers the download step for now.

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
