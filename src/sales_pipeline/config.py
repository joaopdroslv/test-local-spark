"""Pipeline settings, read from environment variables.

The same code runs on a laptop, in Docker or on a cluster: only the environment changes
(the "config in the environment" rule of twelve-factor apps). The defaults below are for
local development inside the devcontainer, so nothing needs to be set to get started.

Every variable is prefixed with SALES_PIPELINE_ to avoid clashing with other tools:

    SALES_PIPELINE_DATA_DIR        root of all datasets (default: data)
    SALES_PIPELINE_DRIVER_MEMORY   Spark driver memory (default: 4g)
    SALES_PIPELINE_SPARK_MASTER    Spark master URL, e.g. local[4] (default: unset, see spark.py)
    SALES_PIPELINE_LOG_LEVEL       level of our own Python logs (default: INFO)
    SALES_PIPELINE_SPARK_LOG_LEVEL level of Spark's JVM logs, log4j (default: WARN; see below)
    SALES_PIPELINE_SPARK_JARS      extra jars for Spark, comma-separated, globs allowed
                                   (default: none; the devcontainer image sets the s3a jars)
    SALES_PIPELINE_LAKE_ENDPOINT   S3 API of the lake (default: http://host.docker.internal:9100)
    SALES_PIPELINE_LAKE_ACCESS_KEY lake credentials (default: the local RustFS ones of
    SALES_PIPELINE_LAKE_SECRET_KEY   docker-compose.yml, which reads the same two variables)
    SALES_PIPELINE_USER_HASH_SALT  secret mixed into the hash of each user_id in silver
                                   (default: a local one; changing it changes every hash)

Paths are plain strings, not pathlib.Path: from Step 5 on they become object storage
URIs (s3a://bucket/...), which Path cannot represent.
"""

import os
from dataclasses import dataclass, field

ENV_PREFIX = "SALES_PIPELINE_"

# Where the devcontainer finds the lake. It is not on the compose network, so it can't use
# the service name (http://rustfs:9000); it goes through the port RustFS publishes on the
# host. host.docker.internal is the host as seen from any container under Docker Desktop.
# Containers on the compose network (the producer, a Spark cluster) use http://rustfs:9000.
DEFAULT_LAKE_ENDPOINT = "http://host.docker.internal:9100"


def _env(name: str, default: str) -> str:

    return os.environ.get(ENV_PREFIX + name, default)


@dataclass(frozen=True)
class Settings:

    data_dir: str
    # In local mode every task runs as a thread inside the driver JVM and shares its heap,
    # so this is effectively the memory of the whole "cluster". Spark's default (1g) is
    # too little for wide aggregations over millions of events.
    driver_memory: str
    # None = let Spark decide (spark-submit --master, or local[*] when run with plain python)
    spark_master: str | None
    log_level: str
    # Spark logs a lot at INFO (every stage, task and block); WARN keeps the console readable.
    # When the JVM is started from Python, Spark pins its console output at WARN: only
    # quieter levels (ERROR, FATAL, OFF) have an effect. To follow a job in detail, use
    # the Spark UI (http://localhost:4040) instead of INFO logs.
    spark_log_level: str
    # Jars the environment provides (e.g. hadoop-aws + AWS SDK for s3a://). Which jars exist
    # where is a property of the image, so the image sets it, not the code
    spark_jars: str
    lake_endpoint: str
    lake_access_key: str
    # repr=False: a logged or printed Settings must never show the secret
    lake_secret_key: str = field(repr=False)
    # Silver keeps sha256(salt + user_id) instead of the user_id. Secret: without it, hashing
    # every possible id (a few billion) would map the hashes back to the ids in minutes
    user_hash_salt: str = field(repr=False)

    @property
    def rees46_dir(self) -> str:
        """REES46 source files (monthly .csv.gz): the source system, outside the lake."""

        return f"{self.data_dir}/source/rees46"

    @property
    def erp_db_path(self) -> str:
        """The simulated ERP database (SQLite file): another source system."""

        return f"{self.data_dir}/source/erp/erp.db"

    @property
    def landing_events_uri(self) -> str:
        """Where the producer delivers the events (docs/data-contract.md)."""

        return self.lake_uri("landing", "events")

    @property
    def bronze_events_uri(self) -> str:
        """The bronze events table (Parquet, partitioned by `_landing_date`)."""

        return self.lake_uri("bronze", "events")

    @property
    def bronze_erp_uri(self) -> str:
        """The ERP's daily snapshots, one table per folder (Parquet, by `_snapshot_date`)."""

        return self.lake_uri("bronze", "erp")

    @property
    def silver_events_uri(self) -> str:
        """The silver events table (Parquet, partitioned by `event_date`)."""

        return self.lake_uri("silver", "events")

    @property
    def silver_sessions_uri(self) -> str:
        """The silver sessions table, one row per visit (Parquet, by `session_date`)."""

        return self.lake_uri("silver", "sessions")

    @property
    def silver_purchases_uri(self) -> str:
        """The silver purchases table, one row per purchase (Parquet, by `event_date`)."""

        return self.lake_uri("silver", "purchases")

    @property
    def quarantine_events_uri(self) -> str:
        """The bronze event rows that failed the data quality checks, with their reasons
        (Parquet, by `_landing_date`). A bucket of its own: the rows carry personal data."""

        return self.lake_uri("quarantine", "events")

    @property
    def gold_daily_sales_uri(self) -> str:
        """Purchases and revenue per day, category and brand (Parquet, by `sale_date`)."""

        return self.lake_uri("gold", "daily_sales")

    @property
    def gold_monthly_category_growth_uri(self) -> str:
        """Revenue per month and category, with the growth over the month before (Parquet,
        one file, rebuilt whole)."""

        return self.lake_uri("gold", "monthly_category_growth")

    @property
    def gold_top_products_uri(self) -> str:
        """The top products of each month within their department (Parquet, by `month`)."""

        return self.lake_uri("gold", "top_products")

    @property
    def gold_top_customers_uri(self) -> str:
        """The top customers of each month (Parquet, by `month`)."""

        return self.lake_uri("gold", "top_customers")

    def lake_uri(self, bucket: str, *parts: str) -> str:
        """`lake_uri("bronze", "orders")` -> "s3a://bronze/orders" (s3a: Hadoop's S3 client)."""

        return "/".join([f"s3a://{bucket}", *parts])


def load_settings() -> Settings:
    """Read the settings from the environment.

    A function instead of a module-level constant, so the environment is read when a job
    starts (and tests can change it), not once at import time.
    """

    return Settings(
        data_dir=_env(name="DATA_DIR", default="data").rstrip("/"),
        driver_memory=_env(name="DRIVER_MEMORY", default="4g"),
        spark_master=_env(name="SPARK_MASTER", default="") or None,
        log_level=_env(name="LOG_LEVEL", default="INFO").upper(),
        spark_log_level=_env(name="SPARK_LOG_LEVEL", default="WARN").upper(),
        spark_jars=_env(name="SPARK_JARS", default=""),
        lake_endpoint=_env(name="LAKE_ENDPOINT", default=DEFAULT_LAKE_ENDPOINT).rstrip("/"),
        lake_access_key=_env(name="LAKE_ACCESS_KEY", default="sales-pipeline"),
        lake_secret_key=_env(name="LAKE_SECRET_KEY", default="sales-pipeline-secret"),
        user_hash_salt=_env(name="USER_HASH_SALT", default="sales-pipeline-user-salt"),
    )
