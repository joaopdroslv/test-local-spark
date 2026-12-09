"""Unit tests of the SparkSession factory helpers (no SparkSession needed)."""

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
