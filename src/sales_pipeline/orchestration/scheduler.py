"""The scheduler: runs the scheduled jobs (jobs.py) on their cron (TODO 6.1c, an early 10.5).

    uv run python -m sales_pipeline.orchestration.scheduler   (in the stack: service `scheduler`)

APScheduler in one process, no database, no web UI: for a few jobs on a cron schedule that
is all an orchestrator needs to do (Airflow & co. add dependencies between tasks, retries,
backfills and a UI, at the price of a whole stack).

- One job at a time (a single worker): two local Spark sessions would need twice the memory.
- A job still running when its next turn comes is not started again (max_instances=1), and
  turns missed meanwhile collapse into one (coalesce).
- Every job also runs once at startup, so a fresh stack fills bronze right away.
- A wrong cron expression fails at startup (ValueError), not at the first run.
"""

import logging
import signal
from datetime import UTC, datetime

from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.orchestration.jobs import run_job, scheduled_jobs

# Explicit name: run as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.orchestration.scheduler")


def build_scheduler(jobs: dict[str, str]) -> BlockingScheduler:
    """A scheduler for `jobs` ({job: cron expression}), not started yet."""
    scheduler = BlockingScheduler(
        executors={"default": ThreadPoolExecutor(max_workers=1)}, timezone=UTC
    )
    now = datetime.now(UTC)
    for job, cron in jobs.items():
        scheduler.add_job(
            run_job,
            CronTrigger.from_crontab(cron, timezone=UTC),
            args=[job],
            id=job,
            next_run_time=now,  # once at startup too
            max_instances=1,
            coalesce=True,
            misfire_grace_time=None,  # a turn delayed by the one-job-at-a-time queue still runs
        )
    return scheduler


def main() -> None:
    configure_logging()
    scheduler = build_scheduler(scheduled_jobs(load_settings()))

    # docker stop sends SIGTERM: stop scheduling, and let a running job finish (the process
    # exits once the worker thread is done; the compose gives it stop_grace_period)
    def stop(signum: int, _frame: object) -> None:
        logger.info(
            "%s received: no new runs, waiting for a running job", signal.Signals(signum).name
        )
        scheduler.shutdown(wait=False)

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, stop)

    for job in scheduler.get_jobs():
        logger.info("Scheduled %s: %s", job.id, job.trigger)
    scheduler.start()


if __name__ == "__main__":
    main()
