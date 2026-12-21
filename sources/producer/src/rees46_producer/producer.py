"""Replay producer: the REES46 source files replayed into the landing bucket as live events.

    uv run rees46-producer          (settings: PRODUCER_* environment variables, see config.py)

Reads the source files in event_time order (each file is sorted and the months follow each
other: TODO 4.2 findings), shifts each event's time so the replay starts "now", and every
PRODUCER_FLUSH_INTERVAL_SECONDS writes the events whose (shifted) time has come as one
gzipped JSON Lines object under s3://landing/events/. What it delivers is
docs/data-contract.md.

After each batch it saves its position (file + line) in a local state file, so a restart
continues where it stopped instead of starting over. Delivery is at least once: a crash
between an upload and the save re-sends that batch (same event_ids) after the restart.
SIGTERM / SIGINT stop it cleanly between batches. It exits when the source is exhausted.
To replay from the beginning again, delete the state file.

No Spark, no dependency on the pipeline (sales_pipeline): a small process playing the
source system, whose only link to the pipeline is the data contract. The sink is a plain function
(key, bytes) -> None, so another destination (Kafka, Step 11) is another function.
"""

import csv
import gzip
import json
import logging
import os
import signal
import threading
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from itertools import islice
from pathlib import Path

import boto3
from botocore.config import Config

from rees46_producer.config import Settings, load_settings

# Explicit name: with `python -m` the module runs as "__main__"
logger = logging.getLogger("rees46_producer.producer")

LANDING_BUCKET = "landing"
EVENTS_PREFIX = "events"
SOURCE_SUFFIX = ".csv.gz"

# Where a batch goes: (object key, gzipped bytes) -> None
Sink = Callable[[str, bytes], None]


@dataclass(frozen=True)
class Position:
    """How far the replay got: the first `line` data lines of `file` were sent."""

    file: str | None = None  # None: nothing sent yet
    line: int = 0
    batch: int = 0  # batches written so far (the counter in the object names)


@dataclass(frozen=True)
class SourceRow:

    file: str  # 2019-Oct.csv.gz
    line: int  # 1 = the first data line (header excluded)
    time: datetime  # the source event_time
    fields: dict[str, str]  # the CSV row as text, by column name

    @property
    def event_id(self) -> str:
        """`2019-Oct:17`: traceable to the source row, the same when re-sent."""

        return f"{self.file.removesuffix(SOURCE_SUFFIX)}:{self.line}"


def source_files(source_dir: Path) -> list[Path]:
    """The monthly files in calendar order (alphabetically, Dec < Nov < Oct).

    Only finished downloads: `*.csv.gz` leaves out a `*.csv.gz.part`.
    """

    return sorted(
        source_dir.glob(f"*{SOURCE_SUFFIX}"),
        key=lambda path: datetime.strptime(path.name.removesuffix(SOURCE_SUFFIX), "%Y-%b"),
    )


def parse_source_time(text: str) -> datetime:
    """`2019-10-01 00:00:04 UTC` (the source's only format, TODO 4.2) -> aware datetime."""

    return datetime.fromisoformat(text.removesuffix(" UTC")).replace(tzinfo=UTC)


def read_source(source_dir: Path, start: Position) -> Iterator[SourceRow]:
    """The source rows after `start`, file after file, lazily (a month is ~6-9 GB of text)."""

    files = source_files(source_dir)
    if not files:
        # An error, not "nothing to replay": run before the download (or with a wrong mount),
        # the producer would otherwise exit 0 and stay stopped. Failing, it gets restarted
        # (restart: on-failure) until the files are there
        raise FileNotFoundError(f"No *{SOURCE_SUFFIX} files in {source_dir}: download them first")
    names = [path.name for path in files]
    if start.file is not None and start.file not in names:
        raise FileNotFoundError(f"{start.file} (the saved position) is not in {source_dir}")
    first = names.index(start.file) if start.file is not None else 0

    for path in files[first:]:
        skip = start.line if path.name == start.file else 0
        with gzip.open(path, "rt", encoding="utf-8", newline="") as text:
            reader = csv.DictReader(text)
            if not reader.fieldnames:  # reads the header line
                raise ValueError(f"{path.name} has no header")
            # Skip the lines already sent as raw text, without parsing them. gzip can't
            # seek: resuming deep into a month still decompresses everything before it
            for _ in islice(text, skip):
                pass
            for line, fields in enumerate(reader, start=skip + 1):
                yield SourceRow(path.name, line, parse_source_time(fields["event_time"]), fields)


def iso_ms(moment: datetime) -> str:
    """ISO-8601 UTC with milliseconds: `2026-12-10T15:39:51.250Z`."""

    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def to_event(row: SourceRow, event_time: datetime, sent_at: datetime) -> dict:
    """A source row as a landing event (the "Fields" table of docs/data-contract.md)."""

    fields = row.fields
    return {
        "event_id": row.event_id,
        "event_time": iso_ms(event_time),
        "event_type": fields["event_type"],
        "product_id": int(fields["product_id"]),
        # Python ints are exact at any size: ~2.1e18 is written digit by digit
        "category_id": int(fields["category_id"]),
        # The source's empty fields are unknown values: JSON null, never a missing key
        "category_code": fields["category_code"] or None,
        "brand": fields["brand"] or None,
        # A float prints as the shortest text that reads back as the same number, so a
        # source price with 2 decimals never gets more: "130.70" -> 130.7
        "price": float(fields["price"]),
        "user_id": int(fields["user_id"]),
        "user_session": fields["user_session"] or None,
        "sent_at": iso_ms(sent_at),
    }


def encode_batch(events: list[dict]) -> bytes:
    """Gzipped JSON Lines, UTF-8. mtime=0: the same events always give the same bytes."""

    text = "".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events)
    return gzip.compress(text.encode("utf-8"), mtime=0)


def batch_key(sent_at: datetime, number: int) -> str:
    """Partitioned by arrival time: `events/date=.../hour=.../batch-<sent_at>-<number>`."""

    return (
        f"{EVENTS_PREFIX}/date={sent_at:%Y-%m-%d}/hour={sent_at:%H}/"
        f"batch-{sent_at:%Y%m%dT%H%M%SZ}-{number:06d}.jsonl.gz"
    )


def replay(
    rows: Iterator[SourceRow],
    sink: Sink,
    position: Position,
    save: Callable[[Position], None],
    *,
    speedup: float,
    flush_interval: float,
    clock: Callable[[], datetime],
    wait: Callable[[float], bool],
) -> Position:
    """Send `rows` to `sink` in batches paced by `clock`; return the last position saved.

    `wait(seconds)` sleeps and returns True when the producer must stop (`Event.wait`).
    The replay clock starts at the first row: it is due now, and every later row
    `(its time - the first row's time) / speedup` after it. A restart starts the clock again
    at the next row: the downtime is skipped, not caught up in a burst.
    """

    pending = next(rows, None)
    if pending is None:
        logger.info("Nothing left to replay")
        return position
    replay_start, source_start = clock(), pending.time
    logger.info("Replay clock: %s (source) = %s", source_start, replay_start)

    next_flush = replay_start + timedelta(seconds=flush_interval)
    # A fixed cadence: the time spent building and uploading a batch counts toward the
    # interval, so an event waits at most one interval (or one batch, if that takes longer)
    while not wait(max(0.0, (next_flush - clock()).total_seconds())):
        sent_at = clock()
        next_flush = sent_at + timedelta(seconds=flush_interval)
        # How far the source has "happened" by now: every row up to it is due
        horizon = source_start + (sent_at - replay_start) * speedup
        batch: list[SourceRow] = []
        while pending is not None and pending.time <= horizon:
            batch.append(pending)
            pending = next(rows, None)

        if batch:
            number = position.batch + 1
            key = batch_key(sent_at=sent_at, number=number)
            events = [
                to_event(
                    row=row,
                    event_time=replay_start + (row.time - source_start) / speedup,
                    sent_at=sent_at,
                )
                for row in batch
            ]
            sink(key, encode_batch(events))
            # Saved only after the upload: a crash in between re-sends the batch (at least
            # once), it never skips it
            position = Position(batch[-1].file, batch[-1].line, number)
            save(position)
            logger.info("%s: %d events, up to %s", key, len(batch), batch[-1].event_id)

        if pending is None:
            logger.info("Replay finished: the source is exhausted")
            return position

    logger.info("Stopped at %s", position)
    return position


def load_position(path: Path) -> Position:

    if not path.exists():
        return Position()
    return Position(**json.loads(path.read_text(encoding="utf-8")))


def save_position(path: Path, position: Position) -> None:
    """Write a new file, then rename it over the old one (atomic): a crash leaves the old
    position or the new one, never half a file."""

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(asdict(position)), encoding="utf-8")
    os.replace(temporary, path)


def s3_sink(settings: Settings, bucket: str = LANDING_BUCKET) -> Sink:
    """One `PutObject` per batch: S3 shows an object whole or not at all (atomic batches)."""

    client = boto3.client(
        "s3",
        endpoint_url=settings.lake_endpoint,
        aws_access_key_id=settings.lake_access_key,
        aws_secret_access_key=settings.lake_secret_key,
        region_name="us-east-1",  # the SDK insists on one; RustFS ignores it
        # http://host/bucket/key, like fs.s3a.path.style.access (see spark.py)
        config=Config(s3={"addressing_style": "path"}),
    )

    def put(key: str, body: bytes) -> None:

        client.put_object(Bucket=bucket, Key=key, Body=body)

    return put


def main() -> None:

    settings = load_settings()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)-8s %(name)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    source, state = Path(settings.source_dir), Path(settings.state_path)

    # docker stop sends SIGTERM, Ctrl+C SIGINT: finish the current batch, then exit
    stop = threading.Event()

    def request_stop(signum: int, _frame: object) -> None:

        logger.info("%s received, stopping", signal.Signals(signum).name)
        stop.set()

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, request_stop)

    position = load_position(state)
    logger.info(
        "Replaying %s from %s to s3://%s/%s/ (speedup %s, a batch every %ss)",
        source,
        position,
        LANDING_BUCKET,
        EVENTS_PREFIX,
        settings.speedup,
        settings.flush_interval_seconds,
    )
    replay(
        rows=read_source(source_dir=source, start=position),
        sink=s3_sink(settings),
        position=position,
        save=partial(save_position, state),
        speedup=settings.speedup,
        flush_interval=settings.flush_interval_seconds,
        clock=lambda: datetime.now(UTC),
        wait=stop.wait,
    )


if __name__ == "__main__":
    main()
