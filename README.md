# Chicago Taxi pipeline

A local pipeline that downloads one quarter of Chicago taxi trips, cleans them with Spark and gives a BI team three ready-to-use tables in Postgres. Airflow runs it, and Docker Compose starts everything.

- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Launch](#launch)
- [Query the results](#query-the-results)
- [Dashboard (optional)](#dashboard-optional)
- [Data and download](#data-and-download)
- [Offline mode](#offline-mode)
- [Tests](#tests)
- [Technical choices and trade-offs](#technical-choices-and-trade-offs)
- [Results](#results)
- [Tested platforms](#tested-platforms)
- [With more time](#with-more-time)

## Architecture

```mermaid
flowchart TD
    api["Chicago Open Data API"]
    subgraph lake["Data lake: SeaweedFS (S3)"]
        bronze["BRONZE<br/>original CSV files, one folder per month"]
        silver["SILVER (Delta)<br/>clean trips + rejected trips"]
        gold["GOLD (Delta)<br/>daily_revenue, trip_duration, top_pickup_zones"]
    end
    postgres[("Postgres<br/>database gold")]
    bi["BI team<br/>SQL, read-only user"]

    api -->|"1. ingest (Python)"| bronze
    bronze -->|"2. silver (Spark): types, duplicates, rules"| silver
    silver -->|"3. quality (Spark): stops a bad month<br/>4. gold (Spark): zone names, aggregates"| gold
    gold -->|"5. publish (Spark): one transaction"| postgres
    postgres --> bi
    postgres -.->|"BI mode"| metabase["Metabase<br/>dashboard, optional"]
```

One Airflow DAG, `taxi_pipeline`, runs these five tasks for each month. Spark runs as a standalone cluster with one master and one worker. The Spark driver runs in the Airflow scheduler container.

| Folder | Content |
|---|---|
| `dags/` | the DAG, with no data logic |
| `src/taxi_pipeline/` | ingestion, silver, quality, gold and publishing |
| `sql/` | Postgres setup, the three BI queries and the dashboard queries |
| `docker/` | the Airflow and Spark images |
| `config/` | settings for offline mode, BI mode and the end-to-end test |
| `tests/` | unit tests, end-to-end test and the sample |

## Prerequisites

- Git, and Docker with Compose. Nothing else is installed on your machine.
- 5 GB of memory for Docker. The container limits add up to 4.5 GB (4608 MiB).
- Disk space: the four images take 5.6 GB, and the data under 1 GB.
- Free ports 8080, 8081 and 5432. To change one, create a `.env` file with `AIRFLOW_PORT`, `SPARK_UI_PORT` or `POSTGRES_PORT`, for example `AIRFLOW_PORT=8090`.

## Launch

1. Get the code:

   ```bash
   git clone https://github.com/Restitutor-Orbis1/taxi-pipeline.git
   ```

   ```bash
   cd taxi-pipeline
   ```

2. Build the images and start the stack. The command returns when every service is healthy:

   ```bash
   docker compose up -d --wait
   ```

3. Start the pipeline. The DAG is paused at first, so that you choose when the download starts. This runs January, February, then March 2023:

   ```bash
   docker compose exec airflow-scheduler airflow dags unpause taxi_pipeline
   ```

4. Follow the three runs, until each one is `success`. February and March took 6 to 7 minutes each on the test machine ([times](#time)). If a download fails, see the [known problem](#memory) with SeaweedFS:

   ```bash
   docker compose exec airflow-scheduler airflow dags list-runs taxi_pipeline
   ```

   You can also use the Airflow page at http://localhost:8080, with user `admin` and password `admin`. The Spark master page is at http://localhost:8081.

5. Stop the stack. The data stays in Docker volumes:

   ```bash
   docker compose down
   ```

All passwords are defaults for local use only, and the ports only listen on your own machine.

To run a month again, clear its tasks. The month is replaced, not duplicated:

```bash
docker compose exec airflow-scheduler airflow tasks clear taxi_pipeline -s 2023-03-01 -e 2023-03-01 -y
```

## Query the results

The tables are in the `gold` database in Postgres. These commands use `bi`, a read-only user. Each query covers January 2023: change `trip_month` in the file for another month.

Revenue per day ([query](sql/queries/revenue_per_day.sql)):

```bash
docker compose exec postgres psql -U bi -d gold -P pager=off -f /queries/revenue_per_day.sql
```

Average trip duration by hour of the day ([query](sql/queries/average_duration.sql)):

```bash
docker compose exec postgres psql -U bi -d gold -P pager=off -f /queries/average_duration.sql
```

Top 10 pickup zones ([query](sql/queries/top_pickup_zones.sql)):

```bash
docker compose exec postgres psql -U bi -d gold -P pager=off -f /queries/top_pickup_zones.sql
```

Any SQL client also works: `localhost:5432`, database `gold`, user `bi`, password `bi`.

| Table | One row per | Main columns |
|---|---|---|
| `daily_revenue` | day | trips, revenue, fare, tips, tolls, extras, average revenue per trip |
| `trip_duration` | day and hour | trips, average and median duration, average miles |
| `top_pickup_zones` | month and pickup zone | zone name, trips, revenue, rank by trips |

- **Revenue** is `trip_total`, what the customer paid, tips included.
- **Duration** is `trip_seconds`, because the source rounds start and end times to 15 minutes.
- **Zone** is the pickup community area. Trips without one are in a single unranked row, "Unknown or outside Chicago".
- **Days and hours** are in Chicago local time, as in the source.

## Dashboard (optional)

BI mode shows the three tables in a Metabase dashboard: revenue per day, average duration by hour and the top 10 pickup zones. Metabase does not fit in 5 GB next to Spark, so this mode stops the Spark master and worker. Wait until no DAG run is active, then:

```bash
docker compose --env-file config/bi.env up -d
```

The first time, this downloads a 1.1 GB image and takes about a minute and a half more. Then open http://localhost:3000 and sign in with `admin@example.com` and password `chicago-taxi-1`: the dashboard is "Chicago taxi trips". There is nothing to set up. If it is missing, look at the log of the setup job:

```bash
docker compose --env-file config/bi.env logs metabase-setup
```

To go back to Spark, start the stack as usual. Metabase stops, and keeps your changes for next time:

```bash
docker compose up -d --wait
```

If you have a `.env` file, put `--env-file .env` before `--env-file config/bi.env`, because `--env-file` replaces it. To change Metabase's port, set `METABASE_PORT`.

## Data and download

- **Trips:** the City of Chicago's [Taxi Trips](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew) dataset, from 1 January to 31 March 2023: 1,446,439 trips, 644 MB of CSV.
- **Zones:** the city's official list of 77 community areas (dataset `igwz-8jzy`), used to name the pickup zones.

The first task of the DAG downloads the data, so there is no separate step. To download one month to bronze without running the rest, with the stack started:

```bash
docker compose exec airflow-scheduler python -m taxi_pipeline.ingest 2023-01
```

The other months are `2023-02` and `2023-03`. [The script](src/taxi_pipeline/sources.py) calls the SODA API with one filter on `trip_start_timestamp` per day, ordered by `trip_id`, in pages of 50,000 rows. It then compares the number of trips of each day with the API's own count: any difference fails the task. Timeouts, 429 and 5xx errors are tried up to five times.

## Offline mode

This runs the same pipeline on a small sample of real trips in `tests/fixtures`, without calling the city's API. The three months took 9 minutes on the test machine. It has its own volumes, so it never touches the real data. Stop the main stack first, because both use the same ports:

```bash
docker compose down
```

```bash
docker compose --env-file config/offline.env up -d --wait
```

```bash
docker compose --env-file config/offline.env exec airflow-scheduler airflow dags unpause taxi_pipeline
```

Every other command for this stack needs the same `--env-file` option. Stop it before going back to the main stack:

```bash
docker compose --env-file config/offline.env down
```

## Tests

Stop the stack first: there is not enough memory for both.

```bash
docker compose down
```

The 71 unit tests take about a minute. They and lint use the images built at launch. After a code change, run `docker compose build` first, because the code is copied into the images.

```bash
docker compose run --rm unit-tests
```

```bash
docker compose run --rm unit-tests ruff check .
```

```bash
docker compose run --rm unit-tests ruff format --check .
```

The end-to-end test runs the three months on the sample, then compares Postgres with totals computed separately in plain Python. It has its own volumes, and must start on an empty stack. The 7 tests took 8 min 54 s on the test machine:

```bash
docker compose --env-file config/e2e.env down -v
```

```bash
docker compose --env-file config/e2e.env up -d --wait
```

```bash
docker compose --env-file config/e2e.env exec airflow-api-server pytest -s tests/e2e
```

```bash
docker compose --env-file config/e2e.env down -v
```

[CI](.github/workflows/ci.yml) builds the images, then runs lint and the unit tests on every push. The end-to-end test is started by hand on GitHub.

## Technical choices and trade-offs

| Choice | Why | Trade-off |
|---|---|---|
| **Airflow**, LocalExecutor | One machine and one job at a time, so no Celery or Redis | Tasks run in the scheduler container, whose image also needs Java and Spark |
| **Spark standalone**, 1 master and 1 worker | Shows a real cluster within 5 GB | Slower to start than Spark in a single process. A second worker would need more memory, and was not tested |
| **SeaweedFS** for object storage | Open source, S3 API, one container. The MinIO repository is archived | Less known than MinIO |
| **Delta Lake** for silver and gold | A month is replaced in one atomic write, with no catalog service. Plain Parquet can't do that on S3 | More JARs in the images |
| **Bronze as the original CSV** | Exactly what the API sent, so silver and gold can be rebuilt without a new download | Larger than Parquet |
| **One DAG run per month** | A failed month is run again alone | Months run one after the other |
| **Postgres** for the BI team | Works with any SQL client, and the three tables change in one transaction | One more copy of gold |
| **Code copied into the images** | Same behaviour on macOS, Windows and Linux, with no file permission issue | A code change needs a build |

### Data quality

- **Rejected trips** go to a separate table with their reasons and original values: missing key, end before start, duration that is missing, zero or over 4 hours, fare that is missing or zero, missing total.
- **Suspicious trips** stay, with a flag. Zero-mile trips don't count in average miles. Trips above 100 mph don't count in duration or average miles. Trips whose total differs from the sum of its parts count everywhere.
- **Duplicates** are removed on `trip_id`, always keeping the same row.
- **The run stops before gold** if the row counts of bronze and silver don't match, or if more than 10% of the month is rejected.
- **The run stops before publishing** if the trips or revenue in gold differ from silver.

## Results

Every number here was measured on 26 and 27 December 2026, on a Mac with 8 GB of memory, 4900 MiB of it for Docker.

### Data

| Month | Downloaded | Kept | Rejected | Duplicates | Revenue |
|---|---|---|---|---|---|
| January | 414,478 | 405,393 | 9,085 (2.2%) | 0 | $10,310,755.03 |
| February | 446,745 | 436,941 | 9,804 (2.2%) | 0 | $10,899,113.77 |
| March | 585,216 | 571,937 | 13,279 (2.3%) | 0 | $15,280,354.83 |
| **Quarter** | **1,446,439** | **1,414,271** | **32,168 (2.2%)** | **0** | **$36,490,223.63** |

- The rejected trips are worth $455,276.80, or 1.2% of all revenue. Nearly all of it comes from bad durations.
- The average trip lasts 18.7 minutes and brings in $25.80.
- The busiest pickup zones are Near North Side (298,779 trips), O'Hare (238,791) and the Loop (225,151). O'Hare brings in the most: $12,552,759.97.
- In January, 26.0% of the kept trips have a total that differs from the sum of its parts. In a two-day sample, the gap was nearly always exactly $0.50. The cause is unknown.

### Time

| | Download | Silver | Quality | Gold | Publish | Whole run |
|---|---|---|---|---|---|---|
| February | 47 s | 94 s | 50 s | 120 s | 45 s | 6 min 2 s |
| March, first run | 70 s | 125 s | 59 s | 101 s | 42 s | 6 min 44 s |
| March, run again | 56 s | 109 s | 69 s | 101 s | 48 s | 6 min 29 s |

- For January, the download took 45 s and the four Spark tasks 3 min 24 s in total, but they were run separately.
- The three months were never run in one go from an empty stack, so there is no measured time for the whole quarter.
- Running March again left the three Postgres tables exactly the same.

### Memory

Highest use of each container while March ran again, without file cache, read every few seconds. Very short peaks can be missed. Swap is off for every container.

| Container | Limit | Peak |
|---|---|---|
| Spark worker | 1408 MiB | 1332 MiB |
| Airflow scheduler, with the Spark driver | 1280 MiB | 1062 MiB |
| Airflow API server | 704 MiB | 283 MiB |
| Airflow DAG processor | 384 MiB | 191 MiB |
| Spark master | 320 MiB | 284 MiB |
| SeaweedFS | 256 MiB | 192 MiB |
| Postgres | 256 MiB | 29 MiB |
| **Total** | **4608 MiB** | |

In BI mode, the limits add up to 4416 MiB. Metabase peaked at 1205 MiB of its 1536 MiB, on its first start and then under repeated dashboard queries.

**Known problem:** SeaweedFS can run out of memory during a download. It was killed once at its 256 MiB limit, about 40 seconds into a download of March. The next attempt passed with the same settings, and the table above comes from that one. If the `ingest` task fails and `docker compose ps -a` shows SeaweedFS as `Exited (137)`, start it again, then clear the tasks of each failed month, using its first day as the date (March here):

```bash
docker compose up -d --wait
```

```bash
docker compose exec airflow-scheduler airflow tasks clear taxi_pipeline -s 2023-03-01 -e 2023-03-01 -y
```

Nothing is lost: the download writes each day again, and later tasks don't start until it is complete.

## Tested platforms

| Platform | Status | Last tested |
|---|---|---|
| macOS 15.6, arm64 (Docker 29.10.2, Compose 5.8.1) | Full pipeline on real data, unit and end-to-end tests | 27 December 2026 |
| Linux (Ubuntu 26.04), amd64 | Build, unit and end-to-end tests on the sample, in CI | 27 December 2026 |
| Windows with WSL2 | **Not tested** | - |
| Linux, arm64 | **Not tested** | - |

Every image used exists for amd64 and arm64.

## With more time

- **SeaweedFS memory:** find why it can go over its limit, then lower its use or give it more memory. This comes first.
- **Lighter modes:** Spark without a cluster for small machines, and a one-month run.
- **Windows:** run the pipeline on a real Windows machine.
- **Faster runs:** each of the four Spark tasks starts its own Spark application. On such small data, a good part of the time goes there.
- **Table maintenance:** compact the Delta tables and delete old versions, which are kept forever today.
- **Alerts:** send a message when a run fails or the share of rejected trips grows.
- **The $0.50 gap:** find out where it comes from.
