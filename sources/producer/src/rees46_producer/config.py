"""Producer settings, read from PRODUCER_* environment variables.

The producer plays a source system outside the data platform, so it has settings of its
own, not the pipeline's (SALES_PIPELINE_*). The defaults work in the devcontainer:

    PRODUCER_SOURCE_DIR              the REES46 .csv.gz files (default: data/source/rees46)
    PRODUCER_STATE_PATH              its position, a local file (default: data/producer/state.json)
    PRODUCER_SPEEDUP                 1 = real time, 60 = one source hour per minute (default: 1)
    PRODUCER_FLUSH_INTERVAL_SECONDS  how often it writes a batch (default: 60)
    PRODUCER_LAKE_ENDPOINT           S3 API it writes to (default: http://host.docker.internal:9100;
                                     http://rustfs:9000 from the compose network)
    PRODUCER_LAKE_ACCESS_KEY         credentials (default: the local RustFS ones of
    PRODUCER_LAKE_SECRET_KEY           docker-compose.yml)
    PRODUCER_LOG_LEVEL               DEBUG, INFO, WARNING, ERROR (default: INFO)
"""

import os
from dataclasses import dataclass, field

ENV_PREFIX = "PRODUCER_"


def _env(name: str, default: str) -> str:

    return os.environ.get(ENV_PREFIX + name, default)


@dataclass(frozen=True)
class Settings:

    source_dir: str
    state_path: str
    speedup: float
    flush_interval_seconds: float
    lake_endpoint: str
    lake_access_key: str
    # repr=False: a logged or printed Settings must never show the secret
    lake_secret_key: str = field(repr=False)
    log_level: str = "INFO"


def load_settings() -> Settings:
    """Read the settings from the environment (when the producer starts, not at import)."""

    return Settings(
        source_dir=_env(name="SOURCE_DIR", default="data/source/rees46"),
        state_path=_env(name="STATE_PATH", default="data/producer/state.json"),
        speedup=float(_env(name="SPEEDUP", default="1")),
        flush_interval_seconds=float(_env(name="FLUSH_INTERVAL_SECONDS", default="60")),
        lake_endpoint=_env(name="LAKE_ENDPOINT", default="http://host.docker.internal:9100").rstrip(
            "/"
        ),
        lake_access_key=_env(name="LAKE_ACCESS_KEY", default="sales-pipeline"),
        lake_secret_key=_env(name="LAKE_SECRET_KEY", default="sales-pipeline-secret"),
        log_level=_env(name="LOG_LEVEL", default="INFO").upper(),
    )
