"""The scheduler built for {job: cron}: when each job fires, and the overlap rules (not started)."""

from datetime import UTC, datetime

import pytest

from sales_pipeline.orchestration.jobs import run_job
from sales_pipeline.orchestration.scheduler import build_scheduler

NOW = datetime(2026, 12, 11, 10, 2, 30, tzinfo=UTC)


def test_each_job_runs_at_startup_then_on_its_cron_without_overlapping():
    scheduled = build_scheduler(
        {"ingest_erp": "0 3 * * *", "ingest_bronze": "*/5 * * * *"}
    ).get_jobs()

    # The next fire time after NOW, per job: the cron expressions, read in UTC
    assert [
        (job.id, job.func, job.args, job.trigger.get_next_fire_time(None, NOW)) for job in scheduled
    ] == [
        ("ingest_erp", run_job, ("ingest_erp",), datetime(2026, 12, 12, 3, 0, tzinfo=UTC)),
        ("ingest_bronze", run_job, ("ingest_bronze",), datetime(2026, 12, 11, 10, 5, tzinfo=UTC)),
    ]
    for job in scheduled:
        assert job.next_run_time is not None  # runs once at startup
        assert (job.max_instances, job.coalesce, job.misfire_grace_time) == (1, True, None)


def test_a_wrong_cron_expression_fails_at_startup():
    with pytest.raises(ValueError):
        build_scheduler({"ingest_bronze": "every 5 minutes"})
