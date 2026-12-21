"""The landing schema in code matches the data contract (docs/data-contract.md), and so does
what the producer (sources/producer) actually writes: the contract is where the two meet."""

import gzip
import json
import re
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from chispa import assert_df_equality

from rees46_producer.producer import SourceRow, encode_batch, to_event
from sales_pipeline.schemas import LANDING_EVENT_SCHEMA
from sales_pipeline.sources import ERP_BIGINT_COLUMNS, ERP_TABLES

CONTRACT = Path(__file__).parents[1] / "docs" / "data-contract.md"

# | `event_id` | `string` | no | string | rule |
ROW = re.compile(r"^\| `(?P<name>\w+)` \| `(?P<type>[^`]+)` \| (?P<nullable>yes|no) \|")


def contract_section(title: str) -> str:

    return CONTRACT.read_text(encoding="utf-8").split(f"## {title}", 1)[1].split("\n## ", 1)[0]


def test_landing_schema_matches_the_contract_fields_table():

    table = [
        (m["name"], m["type"], m["nullable"] == "yes")
        for m in map(ROW.match, contract_section("Fields").splitlines())
        if m
    ]
    in_code = [(f.name, f.dataType.simpleString(), f.nullable) for f in LANDING_EVENT_SCHEMA]

    assert in_code == table


def test_contract_example_reads_exactly_with_the_schema(spark, tmp_path):

    example = contract_section("Fields").split("```json", 1)[1].split("```", 1)[0]
    event_line = json.dumps(json.loads(example))  # the example is wrapped over lines
    (tmp_path / "batch.jsonl").write_text(event_line + "\n", encoding="utf-8")

    rows = (
        spark.read.schema(LANDING_EVENT_SCHEMA)
        .option("mode", "FAILFAST")  # a value that doesn't fit its type fails the test
        .json(str(tmp_path / "batch.jsonl"))
        .collect()
    )

    assert [row.asDict() for row in rows] == [
        {
            "event_id": "2019-Oct:17",
            "event_time": datetime(2026, 12, 10, 15, 39, 51, 250000),  # session time zone: UTC
            "event_type": "view",
            "product_id": 1004856,
            "category_id": 2053013555631882655,  # > 2^53, yet exact
            "category_code": "electronics.smartphone",
            "brand": "samsung",
            "price": Decimal("130.76"),
            "user_id": 543272936,
            "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
            "sent_at": datetime(2026, 12, 10, 15, 40),
        }
    ]


def test_a_producer_batch_reads_exactly_with_the_schema(spark, tmp_path):

    source_row = {
        "event_time": "2019-10-01 00:00:00 UTC",
        "event_type": "view",
        "product_id": "1004856",
        "category_id": "2053013555631882655",
        "category_code": "electronics.smartphone",
        "brand": "samsung",
        "price": "0.50",
        "user_id": "543272936",
        "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
    }
    rows = [
        SourceRow("2019-Oct.csv.gz", 1, datetime(2019, 10, 1, tzinfo=UTC), source_row),
        SourceRow(
            "2019-Oct.csv.gz",
            2,
            datetime(2019, 10, 1, tzinfo=UTC),
            source_row | {"brand": "", "price": "130.76"},
        ),
    ]
    event_time = datetime(2026, 12, 10, 15, 0, tzinfo=UTC)
    sent_at = datetime(2026, 12, 10, 15, 1, tzinfo=UTC)
    batch = encode_batch(
        [to_event(row=row, event_time=event_time, sent_at=sent_at) for row in rows]
    )
    (tmp_path / "batch.jsonl.gz").write_bytes(batch)
    assert gzip.decompress(batch).count(b"\n") == 2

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


def erp_contract_tables() -> dict[str, list[str]]:
    """{table: its BIGINT columns}, from the ERP part's "Tables" section of the contract."""

    section = CONTRACT.read_text(encoding="utf-8").split("# Data contract: ERP database", 1)[1]
    tables: dict[str, list[str]] = {}
    for line in section.split("## Tables", 1)[1].split("\n## ", 1)[0].splitlines():
        if table := re.match(r"^`(\w+)`: ", line):
            current = tables.setdefault(table[1], [])
        elif column := re.match(r"^\| `(\w+)` \| `BIGINT`", line):
            current.append(column[1])
    return tables


def test_erp_tables_and_bigint_columns_match_the_contract():

    tables = erp_contract_tables()

    assert list(tables) == list(ERP_TABLES)
    assert {t: cols for t, cols in tables.items() if cols} == {
        t: list(cols) for t, cols in ERP_BIGINT_COLUMNS.items()
    }
