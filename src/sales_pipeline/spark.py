"""SparkSession factory shared by every job."""

import glob

from pyspark.sql import SparkSession

from sales_pipeline.config import Settings, load_settings

AQE_EXCLUDED_RULES = "org.apache.spark.sql.execution.adaptive.AQEPropagateEmptyRelation"

# Delta Lake (TODO Step 7): its SQL commands and table operations (the extension) and its
# catalog in place of Spark's own, which then knows Delta tables. The jars come from the
# image (/opt/spark/extra-jars, through SALES_PIPELINE_SPARK_JARS), not from the internet
DELTA_OPTIONS = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}


def build_spark(app_name: str, settings: Settings | None = None) -> SparkSession:
    """Create (or reuse) the SparkSession of a job.

    The master URL is deliberately not hardcoded. Where the job runs is a deployment
    decision, not a code decision, and a `.master()` call in the code would override
    whatever `spark-submit --master` says. Spark resolves it in this order:

    1. SALES_PIPELINE_SPARK_MASTER, when set (e.g. `local[4]` to limit cores);
    2. `spark-submit --master ...` (how jobs reach a cluster, Step 10);
    3. `local[*]`, Spark's default when a script is started with plain `python`.

    `spark.driver.memory` only takes effect when this call starts the JVM, which is the
    case with `python job.py`. Under spark-submit the driver JVM is already running, so
    memory has to be passed as `spark-submit --driver-memory` instead.
    """

    settings = settings or load_settings()

    builder = (
        SparkSession.builder.appName(app_name).config("spark.driver.memory", settings.driver_memory)
        # Dates and times in UTC wherever the job runs: the session time zone decides which
        # day a timestamp falls on (to_date, partitions by day) and how timestamps are shown.
        # Spark's default is the JVM's, i.e. the machine's
        .config("spark.sql.session.timeZone", "UTC")
        # When a stage's output turns out empty, this adaptive-execution rule replaces the
        # rest of the query by an empty relation, and the counts a job observes on its rows
        # (DataFrame.observe, quality/reconciliation.py) are lost with it: `get` then fails
        # (verified on 4.2; an empty quarantine is the usual case). Without the rule the
        # query runs as planned, over no rows: same result
        .config("spark.sql.adaptive.optimizer.excludedRules", AQE_EXCLUDED_RULES)
    )
    if settings.spark_master:
        builder = builder.master(settings.spark_master)
    if settings.spark_jars:
        builder = builder.config("spark.jars", expand_jars(settings.spark_jars))
    for key, value in {**DELTA_OPTIONS, **s3a_options(settings)}.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    # Spark's own logs (log4j in the JVM); our Python logs are set in logging_setup.py.
    # Only WARN or quieter takes effect here (see Settings.spark_log_level).
    spark.sparkContext.setLogLevel(settings.spark_log_level)
    return spark


def expand_jars(spec: str) -> str:
    """Expand globs in a comma-separated jar list into explicit paths.

    Spark's docs say spark.jars accepts globs, but only part of Spark expands them: the
    driver classpath gets the jars, while SparkContext.addJar (which ships jars to the
    executors) logs "Jar /opt/.../*.jar not found". Expanding here gives both the same list.
    A pattern that matches nothing is an error: better to fail now than at the first s3a://.
    """

    jars: list[str] = []
    for entry in (item.strip() for item in spec.split(",")):
        if not entry:
            continue
        matches = sorted(glob.glob(entry)) if any(c in entry for c in "*?[") else [entry]
        if not matches:
            raise FileNotFoundError(f"SALES_PIPELINE_SPARK_JARS: no jar matches {entry!r}")
        jars.extend(matches)
    return ",".join(jars)


def s3a_options(settings: Settings) -> dict[str, str]:
    """Spark options for reading and writing s3a:// paths on the lake.

    `spark.hadoop.*` options are handed to Hadoop's configuration, where the S3A client
    (hadoop-aws) reads its `fs.s3a.*` settings. They only take effect if the hadoop-aws
    jars are on the classpath (SALES_PIPELINE_SPARK_JARS); without them an s3a:// path
    fails with ClassNotFoundException: S3AFileSystem.

    The keys are safe in the Spark UI: Spark redacts any option matching
    spark.redaction.regex (secret, password, token, access.key) in its Environment tab.
    """

    return {
        "spark.hadoop.fs.s3a.endpoint": settings.lake_endpoint,
        "spark.hadoop.fs.s3a.access.key": settings.lake_access_key,
        "spark.hadoop.fs.s3a.secret.key": settings.lake_secret_key,
        # Address buckets as http://host/bucket/key, not http://bucket.host/key: AWS-style
        # virtual-host addressing needs DNS per bucket, which a local store doesn't have
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(
            settings.lake_endpoint.startswith("https://")
        ).lower(),
        # The AWS SDK insists on a region; RustFS ignores it
        "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
    }
