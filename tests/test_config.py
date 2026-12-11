"""Settings come from SALES_PIPELINE_* environment variables, with local defaults."""

import pytest

from sales_pipeline.config import ENV_PREFIX, load_settings


@pytest.fixture
def clean_env(monkeypatch):
    """No SALES_PIPELINE_* variables from whoever runs the tests."""
    import os

    for name in list(os.environ):
        if name.startswith(ENV_PREFIX):
            monkeypatch.delenv(name)
    return monkeypatch


def test_defaults_work_in_the_devcontainer(clean_env):
    settings = load_settings()

    assert settings.data_dir == "data"
    assert settings.rees46_dir == "data/source/rees46"
    assert settings.erp_db_path == "data/source/erp/erp.db"
    assert settings.producer_state_path == "data/producer/state.json"
    assert settings.producer_speedup == 1.0
    assert settings.producer_flush_interval_seconds == 60.0
    assert settings.spark_master is None
    assert settings.spark_jars == ""  # the devcontainer image sets it; nothing by default
    assert settings.lake_endpoint == "http://host.docker.internal:9100"
    assert settings.lake_access_key == "sales-pipeline"
    assert settings.lake_secret_key == "sales-pipeline-secret"


def test_environment_overrides_defaults(clean_env):
    clean_env.setenv("SALES_PIPELINE_LAKE_ENDPOINT", "http://rustfs:9000/")
    clean_env.setenv("SALES_PIPELINE_LAKE_SECRET_KEY", "s3cr3t")
    clean_env.setenv("SALES_PIPELINE_SPARK_MASTER", "local[2]")
    clean_env.setenv("SALES_PIPELINE_PRODUCER_SPEEDUP", "60")
    clean_env.setenv("SALES_PIPELINE_PRODUCER_FLUSH_INTERVAL_SECONDS", "2.5")

    settings = load_settings()

    assert settings.lake_endpoint == "http://rustfs:9000"  # trailing slash removed
    assert settings.lake_secret_key == "s3cr3t"
    assert settings.spark_master == "local[2]"
    assert settings.producer_speedup == 60.0
    assert settings.producer_flush_interval_seconds == 2.5


def test_lake_uri_builds_s3a_paths(clean_env):
    settings = load_settings()

    assert settings.lake_uri("bronze") == "s3a://bronze"
    assert settings.lake_uri("landing", "sales", "date=2025-03-13") == (
        "s3a://landing/sales/date=2025-03-13"
    )


def test_secret_never_shows_in_repr(clean_env):
    clean_env.setenv("SALES_PIPELINE_LAKE_SECRET_KEY", "do-not-log-me")

    settings = load_settings()

    assert "do-not-log-me" not in repr(settings)
    assert "do-not-log-me" not in str(settings)
    assert "lake_access_key='sales-pipeline'" in repr(settings)
