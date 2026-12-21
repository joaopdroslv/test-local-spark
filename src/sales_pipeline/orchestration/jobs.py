"""The scheduled jobs: which pipeline jobs run, when, with which rules, and how one run happens.

To schedule another job (e.g. silver, gold), add it to `scheduled_jobs`. To change when a job
runs, change its cron here: the scheduler reads this file when it starts (in the stack,
`docker compose restart scheduler`).
"""

import logging
import subprocess
import sys
import time

logger = logging.getLogger(__name__)

# {job: cron}. Each job is a module of sales_pipeline.jobs, named <layer>.<table>. Cron: minute
# hour day-of-month month day-of-week, always in UTC
scheduled_jobs = {
    "bronze.events": "*/5 * * * *",  # every 5 minutes
    "bronze.erp": "0 3 * * *",  # every day at 03:00 UTC (midnight in Brasília)
    "silver.events": "0 * * * *",  # every hour, on the hour
    # Every hour, 10 minutes after the events they read (cron has no "after that job": a time
    # gap stands in for the dependency); one after the other, one job at a time
    "silver.sessions": "10 * * * *",
    "silver.purchases": "10 * * * *",
    # Gold reads silver purchases: 10 minutes after them
    "gold.daily_sales": "20 * * * *",
    "gold.top_products": "20 * * * *",
    "gold.top_customers": "20 * * * *",
    # Reads gold daily sales: 10 minutes after it
    "gold.monthly_category_growth": "30 * * * *",
}

# The rules every job runs under (APScheduler's job options)
default_args = {
    # A run still going when the next turn comes: the next turn is not started
    "max_instances": 1,
    # Turns missed meanwhile (that run, or the scheduler down) collapse into one run
    "coalesce": True,
    # A turn delayed by the one-job-at-a-time queue still runs, however late
    "misfire_grace_time": None,
}


def run_job(name: str) -> int:
    """Run `python -m sales_pipeline.jobs.<name>`, log how it went, return its exit code.

    A separate process: a job that crashes or leaks memory never takes the scheduler down,
    and each gets its own Spark session, stopped when it ends. Its output (its logs,
    Spark's) goes straight to the scheduler's stdout / stderr, i.e. `docker compose logs`.
    """

    logger.info("%s: started", name)
    start = time.monotonic()
    result = subprocess.run([sys.executable, "-m", f"sales_pipeline.jobs.{name}"], check=False)
    logger.log(
        logging.INFO if result.returncode == 0 else logging.ERROR,
        "%s: finished with exit code %s in %.0fs",
        name,
        result.returncode,
        time.monotonic() - start,
    )
    return result.returncode
