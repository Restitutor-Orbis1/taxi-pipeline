-- Runs once, when the Postgres volume is empty.
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv gold_password GOLD_DB_PASSWORD
\getenv bi_password BI_DB_PASSWORD

CREATE ROLE airflow LOGIN PASSWORD :'airflow_password';
CREATE DATABASE airflow OWNER airflow;

CREATE ROLE gold LOGIN PASSWORD :'gold_password';
CREATE DATABASE gold OWNER gold;

-- The BI team reads the gold tables and can't change them.
CREATE ROLE bi LOGIN PASSWORD :'bi_password';

\connect gold
SET ROLE gold;

CREATE TABLE daily_revenue (
    trip_month      text NOT NULL,
    trip_date       date PRIMARY KEY,
    trips           bigint NOT NULL,
    revenue_usd     numeric(14, 2) NOT NULL,
    fare_usd        numeric(14, 2) NOT NULL,
    tips_usd        numeric(14, 2) NOT NULL,
    tolls_usd       numeric(14, 2) NOT NULL,
    extras_usd      numeric(14, 2) NOT NULL,
    avg_revenue_usd numeric(14, 2) NOT NULL
);

CREATE TABLE trip_duration (
    trip_month     text NOT NULL,
    trip_date      date,
    trip_hour      integer,
    trips          bigint NOT NULL,
    timed_trips    bigint NOT NULL,
    total_seconds  bigint NOT NULL,
    avg_seconds    numeric(14, 2),
    median_seconds numeric(14, 2),
    avg_miles      numeric(14, 2),
    PRIMARY KEY (trip_date, trip_hour)
);

CREATE TABLE top_pickup_zones (
    trip_month     text NOT NULL,
    pickup_area_id integer,
    zone_name      text NOT NULL,
    trips          bigint NOT NULL,
    revenue_usd    numeric(14, 2) NOT NULL,
    trips_rank     integer,
    -- The unknown zone has no number, and there is one such row per month.
    UNIQUE NULLS NOT DISTINCT (trip_month, pickup_area_id)
);

GRANT SELECT ON ALL TABLES IN SCHEMA public TO bi;
