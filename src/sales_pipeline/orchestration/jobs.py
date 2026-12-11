"""The scheduled jobs: which pipeline jobs run, when (cron), and how one run happens.

To schedule another job (e.g. silver, gold), add it to `scheduled_jobs`, with its cron
expression in config.py like the others.
"""

import logging
import subprocess
import sys
import time

from sales_pipeline.config import Settings

logger = logging.getLogger(__name__)


def scheduled_jobs(settings: Settings) -> dict[str, str]:
    """{job (a module of sales_pipeline.jobs): cron expression}. Jobs due at the same time
    (e.g. at startup) run one after the other, in no guaranteed order.

    Cron: minute hour day-of-month month day-of-week, in UTC. "*/5 * * * *" = every 5
    minutes, "0 3 * * *" = every day at 03:00.
    """
    return {
        "ingest_erp": settings.schedule_erp,
        "ingest_bronze": settings.schedule_bronze,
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
