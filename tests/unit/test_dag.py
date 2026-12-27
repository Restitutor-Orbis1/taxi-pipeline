from datetime import UTC, datetime, timedelta

import monthly_pipeline
import pendulum
import pytest
from airflow.timetables.base import TimeRestriction

from taxi_pipeline.settings import month_of_run


def test_schedule_creates_each_month_once_and_in_order():
    dag = monthly_pipeline.taxi_pipeline()
    until = TimeRestriction(
        pendulum.instance(dag.start_date), pendulum.datetime(2023, 12, 31), True
    )
    months, last = [], None
    while run := dag.timetable.next_dagrun_info(
        last_automated_data_interval=last, restriction=until
    ):
        months.append(month_of_run(run.logical_date))
        last = run.data_interval
    assert months == ["2023-01", "2023-02", "2023-03"]


def test_dates_never_hide_a_task_from_a_manual_run():
    # Airflow shows a run without tasks as a success, so a wrong month must reach `ingest`.
    dag = monthly_pipeline.taxi_pipeline()
    assert dag.end_date is None
    assert dag.start_date.year == 1970


def test_steps_run_in_order_and_spark_uses_its_pool():
    tasks = monthly_pipeline.taxi_pipeline().topological_sort()
    assert [task.task_id for task in tasks] == ["ingest", "silver", "quality", "gold", "publish"]
    assert {task.pool for task in tasks[1:]} == {"spark"}


def test_every_task_is_retried_and_has_a_time_limit():
    for task in monthly_pipeline.taxi_pipeline().tasks:
        assert (task.retries, task.execution_timeout) == (2, timedelta(minutes=30))


@pytest.mark.parametrize(
    "date", [None, datetime(2022, 12, 1, tzinfo=UTC), datetime(2023, 4, 1, tzinfo=UTC)]
)
def test_other_months_are_refused(date):
    with pytest.raises(ValueError, match="No month to process"):
        month_of_run(date)
