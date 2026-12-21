"""The scheduler built for {job: cron}: when each job fires, and its rules (not started)."""

from datetime import UTC, datetime

import pytest

from sales_pipeline.orchestration.jobs import run_job, scheduled_jobs
from sales_pipeline.orchestration.scheduler import build_scheduler

NOW = datetime(2026, 12, 11, 10, 2, 30, tzinfo=UTC)


def test_each_job_runs_at_startup_then_on_its_cron_without_overlapping():

    scheduled = build_scheduler({"bronze.erp": "0 3 * * *", "bronze.events": "*/5 * * * *"})

    # The next fire time after NOW, per job: the cron expressions, read in UTC
    assert [
        (job.id, job.func, job.args, job.trigger.get_next_fire_time(None, NOW))
        for job in scheduled.get_jobs()
    ] == [
        ("bronze.erp", run_job, ("bronze.erp",), datetime(2026, 12, 12, 3, 0, tzinfo=UTC)),
        ("bronze.events", run_job, ("bronze.events",), datetime(2026, 12, 11, 10, 5, tzinfo=UTC)),
    ]
    for job in scheduled.get_jobs():
        assert job.next_run_time is not None  # runs once at startup
        # default_args: no overlapping runs, missed turns collapse, late turns still run
        assert (job.max_instances, job.coalesce, job.misfire_grace_time) == (1, True, None)


def test_by_default_it_schedules_the_jobs_of_jobs_py():

    assert [job.id for job in build_scheduler().get_jobs()] == list(scheduled_jobs)


def test_a_wrong_cron_expression_fails_at_startup():

    with pytest.raises(ValueError):
        build_scheduler({"bronze.events": "every 5 minutes"})
