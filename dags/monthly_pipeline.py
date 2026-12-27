"""One run per month: ingest, silver, quality gate, gold, then publish to Postgres."""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.events import EventsTimetable

from taxi_pipeline.settings import MONTHS, month_of_run


def first_day(month: str) -> datetime:
    return datetime.strptime(month, "%Y-%m").replace(tzinfo=UTC)


def spark_job(job: str) -> BashOperator:
    return BashOperator(
        task_id=job,
        bash_command=(
            'spark-submit --master "$SPARK_MASTER_URL" '
            f"/opt/airflow/src/taxi_pipeline/run_job.py {job} "
            "{{ ti.xcom_pull(task_ids='ingest') }}"
        ),
        pool="spark",
    )


# Airflow creates no task for a run outside the DAG's start and end dates, and shows it as a
# success. So the months are listed one by one, with dates wide enough for `ingest` to always
# run and refuse any other month.
@dag(
    schedule=EventsTimetable([first_day(month) for month in MONTHS]),
    start_date=datetime(1970, 1, 1, tzinfo=UTC),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=1,
    # A short failure repairs itself, and a stuck task doesn't block the pipeline forever.
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=30),
    },
)
def taxi_pipeline():
    @task
    def ingest(logical_date=None) -> str:
        from taxi_pipeline.ingest import ingest_month

        try:
            month = month_of_run(logical_date)
        except ValueError as error:
            raise AirflowFailException(error) from error  # Trying again can't help.
        ingest_month(month)
        return month

    (
        ingest()
        >> spark_job("silver")
        >> spark_job("quality")
        >> spark_job("gold")
        >> spark_job("publish")
    )


taxi_pipeline()
