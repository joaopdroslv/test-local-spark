"""The scheduled jobs and how one run happens (pure Python: no job really runs)."""

import importlib
import logging
import subprocess
import sys

import pytest
from apscheduler.triggers.cron import CronTrigger

from sales_pipeline.orchestration import jobs


@pytest.mark.parametrize("name", list(jobs.scheduled_jobs))
def test_every_scheduled_job_is_a_job_module_with_a_valid_cron(name):

    module = importlib.import_module(f"sales_pipeline.jobs.{name}")

    assert callable(module.main)
    CronTrigger.from_crontab(jobs.scheduled_jobs[name])  # raises ValueError if malformed


def test_run_job_runs_the_job_module_and_returns_its_exit_code(monkeypatch, caplog):

    calls = []

    def fake_run(command, check):

        calls.append(command)
        return subprocess.CompletedProcess(command, returncode=3)

    monkeypatch.setattr(jobs.subprocess, "run", fake_run)

    with caplog.at_level(logging.INFO, logger="sales_pipeline.orchestration.jobs"):
        assert jobs.run_job("bronze.events") == 3

    assert calls == [[sys.executable, "-m", "sales_pipeline.jobs.bronze.events"]]
    assert caplog.records[-1].levelno == logging.ERROR
    assert "bronze.events: finished with exit code 3" in caplog.records[-1].getMessage()
