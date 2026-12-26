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

Every other command for this stack needs the same `--env-file` option. To run the end-to-end test:

```bash
docker compose --env-file config/offline.env exec airflow-api-server pytest -s tests/e2e
```

Then stop it before going back to the main stack:

```bash
docker compose --env-file config/offline.env down
```
