"""Unit tests of the SparkSession factory and its helpers (the last ones need Spark)."""

import pytest
from chispa import assert_df_equality

from sales_pipeline.config import load_settings
from sales_pipeline.spark import expand_jars, s3a_options


def test_expand_jars_resolves_globs_sorted(tmp_path):

    for name in ["b.jar", "a.jar", "notes.txt"]:
        (tmp_path / name).touch()

    assert expand_jars(f"{tmp_path}/*.jar") == f"{tmp_path}/a.jar,{tmp_path}/b.jar"


def test_expand_jars_keeps_explicit_paths_and_skips_blanks(tmp_path):

    (tmp_path / "a.jar").touch()

    assert expand_jars(f" /opt/x.jar , ,{tmp_path}/*.jar") == f"/opt/x.jar,{tmp_path}/a.jar"


def test_expand_jars_fails_when_a_glob_matches_nothing(tmp_path):

    with pytest.raises(FileNotFoundError, match="no jar matches"):
        expand_jars(f"{tmp_path}/*.jar")


def test_s3a_options_follow_the_endpoint_scheme(monkeypatch):

    monkeypatch.setenv("SALES_PIPELINE_LAKE_ENDPOINT", "https://s3.example.com")

    options = s3a_options(load_settings())

    assert options["spark.hadoop.fs.s3a.endpoint"] == "https://s3.example.com"
    assert options["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"
    assert options["spark.hadoop.fs.s3a.path.style.access"] == "true"


def test_the_session_time_zone_is_utc(spark):

    # The test session is built by build_spark, like every job's
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"


def test_adaptive_execution_keeps_empty_queries_as_planned(spark):

    # Else an empty result drops the counts a job observes (quality/reconciliation.py)
    assert spark.conf.get("spark.sql.adaptive.optimizer.excludedRules") == (
        "org.apache.spark.sql.execution.adaptive.AQEPropagateEmptyRelation"
    )


def test_sessions_are_set_up_for_delta_lake(spark):

    assert spark.conf.get("spark.sql.extensions") == "io.delta.sql.DeltaSparkSessionExtension"
    assert spark.conf.get("spark.sql.catalog.spark_catalog") == (
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )


def test_a_delta_table_is_read_back_as_written(spark, tmp_path):

    rows = spark.createDataFrame([(1, "a"), (2, "b")], "id bigint, value string")

    rows.write.format("delta").save(str(tmp_path / "table"))

    assert_df_equality(
        spark.read.format("delta").load(str(tmp_path / "table")),
        rows,
        ignore_row_order=True,
    )


def test_an_empty_delta_table_keeps_its_schema(spark, tmp_path):

    # Plain Parquet can't: a write of no rows leaves no data file to read the schema from
    # (UNABLE_TO_INFER_SCHEMA); Delta keeps it in the table's log
    spark.createDataFrame([], "id bigint, value string").write.format("delta").save(
        str(tmp_path / "table")
    )

    table = spark.read.format("delta").load(str(tmp_path / "table"))

    assert table.schema.simpleString() == "struct<id:bigint,value:string>"
    assert table.count() == 0
