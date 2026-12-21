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
    assert settings.spark_master is None
    assert settings.spark_jars == ""  # the devcontainer image sets it; nothing by default
    assert settings.lake_endpoint == "http://host.docker.internal:9100"
    assert settings.lake_access_key == "sales-pipeline"
    assert settings.lake_secret_key == "sales-pipeline-secret"
    assert settings.user_hash_salt == "sales-pipeline-user-salt"


def test_environment_overrides_defaults(clean_env):

    clean_env.setenv("SALES_PIPELINE_LAKE_ENDPOINT", "http://rustfs:9000/")
    clean_env.setenv("SALES_PIPELINE_LAKE_SECRET_KEY", "s3cr3t")
    clean_env.setenv("SALES_PIPELINE_SPARK_MASTER", "local[2]")
    clean_env.setenv("SALES_PIPELINE_USER_HASH_SALT", "pepper")

    settings = load_settings()

    assert settings.lake_endpoint == "http://rustfs:9000"  # trailing slash removed
    assert settings.lake_secret_key == "s3cr3t"
    assert settings.spark_master == "local[2]"
    assert settings.user_hash_salt == "pepper"


def test_lake_uri_builds_s3a_paths(clean_env):

    settings = load_settings()

    assert settings.lake_uri("bronze") == "s3a://bronze"
    assert settings.landing_events_uri == "s3a://landing/events"
    assert settings.bronze_events_uri == "s3a://bronze/events"
    assert settings.bronze_erp_uri == "s3a://bronze/erp"
    assert settings.silver_events_uri == "s3a://silver/events"
    assert settings.silver_sessions_uri == "s3a://silver/sessions"
    assert settings.silver_purchases_uri == "s3a://silver/purchases"
    assert settings.quarantine_events_uri == "s3a://quarantine/events"
    assert settings.gold_daily_sales_uri == "s3a://gold/daily_sales"
    assert settings.gold_monthly_category_growth_uri == "s3a://gold/monthly_category_growth"
    assert settings.gold_top_products_uri == "s3a://gold/top_products"
    assert settings.gold_top_customers_uri == "s3a://gold/top_customers"
    assert settings.lake_uri("landing", "sales", "date=2025-03-13") == (
        "s3a://landing/sales/date=2025-03-13"
    )


@pytest.mark.parametrize("variable", ["LAKE_SECRET_KEY", "USER_HASH_SALT"])
def test_secrets_never_show_in_repr(clean_env, variable):

    clean_env.setenv(ENV_PREFIX + variable, "do-not-log-me")

    settings = load_settings()

    assert "do-not-log-me" not in repr(settings)
    assert "do-not-log-me" not in str(settings)
    assert "lake_access_key='sales-pipeline'" in repr(settings)
