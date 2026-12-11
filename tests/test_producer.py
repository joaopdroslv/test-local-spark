"""The replay producer: source reading, event format, pacing, position (no lake: a fake sink)."""

import gzip
import json
from datetime import UTC, datetime, timedelta

import pytest
from chispa import assert_df_equality

from sales_pipeline.producer import (
    Position,
    SourceRow,
    batch_key,
    encode_batch,
    load_position,
    read_source,
    replay,
    save_position,
    source_files,
    to_event,
)
from sales_pipeline.schemas import LANDING_EVENT_SCHEMA

DEFAULT_ROW = {
    "event_time": "2019-10-01 00:00:00 UTC",
    "event_type": "view",
    "product_id": "1004856",
    "category_id": "2053013555631882655",
    "category_code": "electronics.smartphone",
    "brand": "samsung",
    "price": "130.76",
    "user_id": "543272936",
    "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
}
SOURCE_START = datetime(2019, 10, 1, tzinfo=UTC)
REPLAY_START = datetime(2026, 12, 10, 15, 0, tzinfo=UTC)


def write_month(folder, name, *rows):
    """A source file: the header, then one line per row (partial dicts over DEFAULT_ROW)."""
    lines = [",".join(DEFAULT_ROW)] + [",".join((DEFAULT_ROW | row).values()) for row in rows]
    (folder / name).write_bytes(gzip.compress(("\n".join(lines) + "\n").encode("utf-8")))


def rows_at(*seconds):
    """Source rows of one file, `seconds` after SOURCE_START each."""
    return iter(
        SourceRow("2019-Oct.csv.gz", line, SOURCE_START + timedelta(seconds=s), DEFAULT_ROW)
        for line, s in enumerate(seconds, start=1)
    )


def decode(body):
    return [json.loads(line) for line in gzip.decompress(body).decode("utf-8").splitlines()]


class FakeClock:
    """Time moves only when the producer waits; after `ticks` waits it asks it to stop."""

    def __init__(self, ticks=100):
        self.now = REPLAY_START
        self.ticks = ticks

    def __call__(self):
        return self.now

    def wait(self, seconds):
        if self.ticks == 0:
            return True
        self.ticks -= 1
        self.now += timedelta(seconds=seconds)
        return False


def test_source_files_in_calendar_order(tmp_path):
    for name in ("2019-Dec.csv.gz", "2019-Oct.csv.gz", "2019-Nov.csv.gz", "2020-Jan.csv.gz.part"):
        (tmp_path / name).touch()

    assert [path.name for path in source_files(tmp_path)] == [
        "2019-Oct.csv.gz",
        "2019-Nov.csv.gz",
        "2019-Dec.csv.gz",
    ]


def test_read_source_numbers_the_lines_of_each_file(tmp_path):
    write_month(tmp_path, "2019-Nov.csv.gz", {"event_time": "2019-11-01 00:00:00 UTC"})
    write_month(tmp_path, "2019-Oct.csv.gz", {}, {"event_time": "2019-10-01 00:00:04 UTC"})

    rows = list(read_source(tmp_path, Position()))

    assert [(row.event_id, row.time) for row in rows] == [
        ("2019-Oct:1", datetime(2019, 10, 1, 0, 0, 0, tzinfo=UTC)),
        ("2019-Oct:2", datetime(2019, 10, 1, 0, 0, 4, tzinfo=UTC)),
        ("2019-Nov:1", datetime(2019, 11, 1, 0, 0, 0, tzinfo=UTC)),
    ]
    assert rows[0].fields == DEFAULT_ROW


@pytest.mark.parametrize(
    ("file", "line", "expected"),
    [
        ("2019-Oct.csv.gz", 1, ["2019-Oct:2", "2019-Nov:1", "2019-Nov:2"]),
        ("2019-Oct.csv.gz", 2, ["2019-Nov:1", "2019-Nov:2"]),
        ("2019-Nov.csv.gz", 1, ["2019-Nov:2"]),
    ],
)
def test_read_source_resumes_after_the_position(tmp_path, file, line, expected):
    write_month(tmp_path, "2019-Oct.csv.gz", {}, {})
    write_month(tmp_path, "2019-Nov.csv.gz", {}, {})

    rows = read_source(tmp_path, Position(file, line))

    assert [row.event_id for row in rows] == expected


def test_read_source_rejects_a_position_in_a_missing_file(tmp_path):
    write_month(tmp_path, "2019-Oct.csv.gz", {})

    with pytest.raises(FileNotFoundError, match="2019-Sep.csv.gz"):
        list(read_source(tmp_path, Position("2019-Sep.csv.gz", 3)))


def test_to_event_follows_the_contract():
    fields = DEFAULT_ROW | {"category_code": "", "brand": "", "price": "130.70", "user_session": ""}
    row = SourceRow("2019-Oct.csv.gz", 17, SOURCE_START, fields)

    event = to_event(
        row,
        event_time=datetime(2026, 12, 10, 15, 39, 51, 250_999, tzinfo=UTC),
        sent_at=datetime(2026, 12, 10, 15, 40, tzinfo=UTC),
    )

    assert event == {
        "event_id": "2019-Oct:17",
        "event_time": "2026-12-10T15:39:51.250Z",
        "event_type": "view",
        "product_id": 1004856,
        "category_id": 2053013555631882655,
        "category_code": None,
        "brand": None,
        "price": 130.7,
        "user_id": 543272936,
        "user_session": None,
        "sent_at": "2026-12-10T15:40:00.000Z",
    }
    assert '"category_id": 2053013555631882655,' in json.dumps(event)  # exact, not a float


def test_batch_key_follows_the_arrival_time():
    sent_at = datetime(2026, 12, 10, 5, 7, 9, 999_000, tzinfo=UTC)

    assert batch_key(sent_at, 42) == (
        "events/date=2026-12-10/hour=05/batch-20261210T050709Z-000042.jsonl.gz"
    )


def test_a_batch_reads_with_the_contract_schema(spark, tmp_path):
    row = SourceRow("2019-Oct.csv.gz", 1, SOURCE_START, DEFAULT_ROW | {"price": "0.50"})
    nulls = SourceRow("2019-Oct.csv.gz", 2, SOURCE_START, DEFAULT_ROW | {"brand": ""})
    sent_at = REPLAY_START + timedelta(seconds=60)
    events = [to_event(r, REPLAY_START, sent_at) for r in (row, nulls)]
    (tmp_path / "batch.jsonl.gz").write_bytes(encode_batch(events))

    actual = spark.read.schema(LANDING_EVENT_SCHEMA).option("mode", "FAILFAST").json(str(tmp_path))

    expected = spark.createDataFrame(
        [
            ("2019-Oct:1", "samsung", "0.50"),
            ("2019-Oct:2", None, "130.76"),
        ],
        "event_id string, brand string, price string",
    ).selectExpr(
        "event_id",
        "timestamp'2026-12-10 15:00:00' AS event_time",
        "'view' AS event_type",
        "1004856L AS product_id",
        "2053013555631882655L AS category_id",
        "'electronics.smartphone' AS category_code",
        "brand",
        "CAST(price AS decimal(10,2)) AS price",
        "543272936L AS user_id",
        "'8187d148-3c41-46d4-b0c0-9c08cd9dc564' AS user_session",
        "timestamp'2026-12-10 15:01:00' AS sent_at",
    )
    assert_df_equality(actual, expected, ignore_nullable=True)


def test_replay_sends_the_rows_that_are_due_at_each_flush():
    sent, saved = {}, []
    clock = FakeClock()

    final = replay(
        rows_at(0, 0, 30, 120, 121, 500),
        sent.__setitem__,
        Position(),
        saved.append,
        speedup=2,
        flush_interval=60,
        clock=clock,
        wait=clock.wait,
    )

    # Flush every 60 s at speedup 2: source seconds up to 120, 240, 360, 480, 600 are due
    flushes = [REPLAY_START + timedelta(seconds=s) for s in (60, 120, 300)]
    assert list(sent) == [batch_key(at, n) for n, at in enumerate(flushes, start=1)]
    batches = [decode(body) for body in sent.values()]
    assert [[e["event_id"] for e in batch] for batch in batches] == [
        ["2019-Oct:1", "2019-Oct:2", "2019-Oct:3", "2019-Oct:4"],
        ["2019-Oct:5"],
        ["2019-Oct:6"],
    ]
    # event_time = replay start + source offset / speedup; sent_at = the flush
    assert [[e["event_time"][11:] for e in batch] for batch in batches] == [
        ["15:00:00.000Z", "15:00:00.000Z", "15:00:15.000Z", "15:01:00.000Z"],
        ["15:01:00.500Z"],
        ["15:04:10.000Z"],
    ]
    assert [{e["sent_at"] for e in batch} for batch in batches] == [
        {"2026-12-10T15:01:00.000Z"},
        {"2026-12-10T15:02:00.000Z"},
        {"2026-12-10T15:05:00.000Z"},
    ]
    assert saved == [
        Position("2019-Oct.csv.gz", 4, 1),
        Position("2019-Oct.csv.gz", 5, 2),
        Position("2019-Oct.csv.gz", 6, 3),
    ]
    assert final == saved[-1]
    assert clock.ticks == 100 - 5  # exits after the last row: no more waiting


def test_a_failed_upload_keeps_the_position():
    saved = []
    clock = FakeClock()

    def failing_sink(key, body):
        raise ConnectionError("the lake is down")

    with pytest.raises(ConnectionError):
        replay(
            rows_at(0),
            failing_sink,
            Position(),
            saved.append,
            speedup=1,
            flush_interval=60,
            clock=clock,
            wait=clock.wait,
        )

    assert saved == []  # a restart sends that batch again: at least once, never skipped


def test_replay_stops_when_asked():
    sent, saved = {}, []
    clock = FakeClock(ticks=1)

    final = replay(
        rows_at(0, 90),
        sent.__setitem__,
        Position(),
        saved.append,
        speedup=1,
        flush_interval=60,
        clock=clock,
        wait=clock.wait,
    )

    assert [decode(body)[0]["event_id"] for body in sent.values()] == ["2019-Oct:1"]
    assert final == saved[-1] == Position("2019-Oct.csv.gz", 1, 1)


def test_the_upload_time_counts_toward_the_interval():
    sent = {}
    clock = FakeClock()

    def slow_sink(key, body):
        sent[key] = body
        clock.now += timedelta(seconds=40)  # every upload takes 40 s

    replay(
        rows_at(0, 90),
        slow_sink,
        Position(),
        lambda position: None,
        speedup=1,
        flush_interval=60,
        clock=clock,
        wait=clock.wait,
    )

    # A flush every 60 s (at 60 and 120), not every 60 s + the upload (at 60 and 160)
    flushes = [REPLAY_START + timedelta(seconds=s) for s in (60, 120)]
    assert list(sent) == [batch_key(at, n) for n, at in enumerate(flushes, start=1)]


def test_every_event_of_a_batch_carries_the_flush_time():
    sent = {}
    clock = FakeClock()

    def slow_rows():  # reading the source takes time too
        for row in rows_at(0, 1, 2):
            clock.now += timedelta(milliseconds=300)
            yield row

    replay(
        slow_rows(),
        sent.__setitem__,
        Position(),
        lambda position: None,
        speedup=1,
        flush_interval=60,
        clock=clock,
        wait=clock.wait,
    )

    [(key, body)] = sent.items()
    assert "batch-20261210T150100Z-" in key
    assert {event["sent_at"] for event in decode(body)} == {"2026-12-10T15:01:00.300Z"}


def test_replay_of_nothing_sends_nothing():
    sent, saved = {}, []
    clock = FakeClock()

    final = replay(
        rows_at(),
        sent.__setitem__,
        Position("2019-Dec.csv.gz", 9, 7),
        saved.append,
        speedup=1,
        flush_interval=60,
        clock=clock,
        wait=clock.wait,
    )

    assert sent == {} and saved == []
    assert final == Position("2019-Dec.csv.gz", 9, 7)


def test_a_restart_continues_from_the_saved_position(tmp_path):
    source, state = tmp_path / "source", tmp_path / "state" / "position.json"
    source.mkdir()
    write_month(source, "2019-Oct.csv.gz", {}, {"event_time": "2019-10-01 00:02:00 UTC"})
    write_month(source, "2019-Nov.csv.gz", {"event_time": "2019-11-01 00:00:00 UTC"})
    sent = {}

    for ticks in (1, 1, 100):  # stopped twice, then runs to the end
        clock = FakeClock(ticks)
        replay(
            read_source(source, load_position(state)),
            sent.__setitem__,
            load_position(state),
            lambda position: save_position(state, position),
            speedup=1,
            flush_interval=60,
            clock=clock,
            wait=clock.wait,
        )

    event_ids = [event["event_id"] for body in sent.values() for event in decode(body)]
    assert event_ids == ["2019-Oct:1", "2019-Oct:2", "2019-Nov:1"]
    assert [key[-15:] for key in sent] == ["000001.jsonl.gz", "000002.jsonl.gz", "000003.jsonl.gz"]
    assert load_position(state) == Position("2019-Nov.csv.gz", 1, 3)


def test_position_file_round_trip(tmp_path):
    path = tmp_path / "producer" / "state.json"
    assert load_position(path) == Position()

    save_position(path, Position("2019-Nov.csv.gz", 123, 4))
    save_position(path, Position("2019-Nov.csv.gz", 456, 5))

    assert load_position(path) == Position("2019-Nov.csv.gz", 456, 5)
    assert [p.name for p in path.parent.iterdir()] == ["state.json"]  # no temporary file left
