"""Producer settings come from PRODUCER_* environment variables, with local defaults."""

import os

import pytest

from rees46_producer.config import ENV_PREFIX, load_settings


@pytest.fixture
def clean_env(monkeypatch):
    """No PRODUCER_* variables from whoever runs the tests."""

    for name in list(os.environ):
        if name.startswith(ENV_PREFIX):
            monkeypatch.delenv(name)
    return monkeypatch


def test_defaults_work_in_the_devcontainer(clean_env):

    settings = load_settings()

    assert settings.source_dir == "data/source/rees46"
    assert settings.state_path == "data/producer/state.json"
    assert settings.speedup == 1.0
    assert settings.flush_interval_seconds == 60.0
    assert settings.lake_endpoint == "http://host.docker.internal:9100"
    assert settings.lake_access_key == "sales-pipeline"
    assert settings.log_level == "INFO"


def test_environment_overrides_defaults(clean_env):

    clean_env.setenv("PRODUCER_SPEEDUP", "60")
    clean_env.setenv("PRODUCER_FLUSH_INTERVAL_SECONDS", "2.5")
    clean_env.setenv("PRODUCER_LAKE_ENDPOINT", "http://rustfs:9000/")
    clean_env.setenv("PRODUCER_STATE_PATH", "/state/position.json")

    settings = load_settings()

    assert settings.speedup == 60.0
    assert settings.flush_interval_seconds == 2.5
    assert settings.lake_endpoint == "http://rustfs:9000"  # trailing slash removed
    assert settings.state_path == "/state/position.json"


def test_secret_never_shows_in_repr(clean_env):

    clean_env.setenv("PRODUCER_LAKE_SECRET_KEY", "do-not-log-me")

    settings = load_settings()

    assert "do-not-log-me" not in repr(settings)
    assert "lake_access_key='sales-pipeline'" in repr(settings)
