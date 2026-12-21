"""The bronze job's input, on local folders: which landing days it reads, and how many lines."""

import gzip
from datetime import date

from pyspark.sql import functions as F

from sales_pipeline import lake
from sales_pipeline.jobs.bronze.events import counted, read_landing
from sales_pipeline.transforms.bronze import to_bronze


def write_landing(root, day, hour, name, *lines):

    folder = root / "events" / f"date={day}" / f"hour={hour:02d}"
    folder.mkdir(parents=True)
    (folder / name).write_bytes(gzip.compress(("\n".join(lines) + "\n").encode("utf-8")))


def test_read_landing_reads_only_the_recent_days(spark, tmp_path):

    write_landing(tmp_path, "2026-12-01", 0, "old.jsonl.gz", "old line")
    write_landing(tmp_path, "2026-12-09", 23, "yesterday.jsonl.gz", "line 1")
    write_landing(tmp_path, "2026-12-10", 15, "today.jsonl.gz", "line 2", "line 3")

    lines = read_landing(spark=spark, source=str(tmp_path / "events"), first_day=date(2026, 12, 9))

    assert sorted(
        (row.value, row.date, row.hour, row._source_file.rsplit("/events/", 1)[1])
        for row in lines.collect()
    ) == [
        ("line 1", date(2026, 12, 9), 23, "date=2026-12-09/hour=23/yesterday.jsonl.gz"),
        ("line 2", date(2026, 12, 10), 15, "date=2026-12-10/hour=15/today.jsonl.gz"),
        ("line 3", date(2026, 12, 10), 15, "date=2026-12-10/hour=15/today.jsonl.gz"),
    ]


def test_read_landing_of_an_empty_landing_is_none(spark, tmp_path):

    assert (
        read_landing(spark=spark, source=str(tmp_path / "events"), first_day=date(2026, 12, 9))
        is None
    )


def test_the_lines_are_counted_by_the_query_that_reads_them(spark, tmp_path):

    write_landing(tmp_path, "2026-12-01", 0, "old.jsonl.gz", "old line")
    write_landing(tmp_path, "2026-12-10", 15, "today.jsonl.gz", "line 1", "", "line 3")
    lines = read_landing(spark=spark, source=str(tmp_path / "events"), first_day=date(2026, 12, 9))

    observed, seen = counted(lines)
    lake.overwrite_partitions(
        df=to_bronze(lines=observed, ingested_at=F.current_timestamp()),
        uri=str(tmp_path / "bronze"),
        column="_landing_date",
    )

    # The lines of the days read, the empty one too; not those of older days
    assert seen.get == {"rows": 3}


def test_no_lines_in_the_days_read_are_counted_as_0(spark, tmp_path):

    # Only older days in landing: the write has no rows (with Spark's adaptive execution the
    # count was lost with them: build_spark turns that rule off)
    write_landing(tmp_path, "2026-12-01", 0, "old.jsonl.gz", "old line")
    lines = read_landing(spark=spark, source=str(tmp_path / "events"), first_day=date(2026, 12, 9))

    observed, seen = counted(lines)
    lake.overwrite_partitions(
        df=to_bronze(lines=observed, ingested_at=F.current_timestamp()),
        uri=str(tmp_path / "bronze"),
        column="_landing_date",
    )

    assert seen.get == {"rows": 0}
