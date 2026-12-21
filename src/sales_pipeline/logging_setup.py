"""Logging configuration for the jobs.

A job produces two streams of logs:
- ours: Python `logging`, configured here once per process by `configure_logging()`;
- Spark's: log4j inside the JVM, whose level `build_spark()` sets (SPARK_LOG_LEVEL).

Why `logging` instead of `print`: every line gets a timestamp, a level and the module it
came from; the verbosity changes through an env var without touching code; and log
collectors (Docker, Airflow, a cluster) can filter and parse it.

Usage, in every module that logs:

    import logging
    logger = logging.getLogger(__name__)   # named after the module: sales_pipeline.jobs.x
    logger.info("Read %s rows", count)     # lazy %-formatting, not f-strings

and once, at the start of each job's main():

    configure_logging()
"""

import logging

from sales_pipeline.config import Settings, load_settings

LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s - %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def configure_logging(settings: Settings | None = None) -> None:
    """Configure the root logger: format, level and output (stderr)."""

    settings = settings or load_settings()

    level = logging.getLevelNamesMapping().get(settings.log_level)
    if level is None:
        raise ValueError(f"Invalid SALES_PIPELINE_LOG_LEVEL: {settings.log_level!r}")

    # force=True replaces any handler configured before (e.g. by an imported library)
    logging.basicConfig(level=level, format=LOG_FORMAT, datefmt=DATE_FORMAT, force=True)

    # py4j is the bridge between Python and the Spark JVM; at INFO it logs every
    # connection it opens or closes, which is noise for us
    logging.getLogger("py4j").setLevel(logging.WARNING)
