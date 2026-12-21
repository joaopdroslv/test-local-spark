"""Unit tests of the SparkSession factory and its helpers (only the last test needs Spark)."""

import pytest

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
