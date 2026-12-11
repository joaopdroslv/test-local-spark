"""The scheduled jobs and how one run happens (pure Python: no job really runs)."""

import logging
import subprocess
import sys

from sales_pipeline.config import Settings
from sales_pipeline.orchestration import jobs


def test_jobs_and_their_cron_come_from_the_settings():
    settings = Settings(
        data_dir="data",
        driver_memory="1g",
        spark_master=None,
        log_level="INFO",
        spark_log_level="WARN",
        spark_jars="",
        lake_endpoint="http://lake.invalid:9000",
        lake_access_key="test",
        lake_secret_key="test",
        schedule_bronze="*/2 * * * *",
        schedule_erp="30 1 * * *",
    )

    assert list(jobs.scheduled_jobs(settings).items()) == [
        ("ingest_erp", "30 1 * * *"),
        ("ingest_bronze", "*/2 * * * *"),
    ]


def test_run_job_runs_the_job_module_and_returns_its_exit_code(monkeypatch, caplog):
    calls = []

    def fake_run(command, check):
        calls.append(command)
        return subprocess.CompletedProcess(command, returncode=3)

    monkeypatch.setattr(jobs.subprocess, "run", fake_run)

    with caplog.at_level(logging.INFO, logger="sales_pipeline.orchestration.jobs"):
        assert jobs.run_job("ingest_bronze") == 3

    assert calls == [[sys.executable, "-m", "sales_pipeline.jobs.ingest_bronze"]]
    assert caplog.records[-1].levelno == logging.ERROR
    assert "ingest_bronze: finished with exit code 3" in caplog.records[-1].getMessage()
