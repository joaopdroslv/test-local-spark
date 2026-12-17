# Data contract: landing events

**Version 1** · producer: the REES46 replay (`sources/producer/`, TODO 5.5) · consumer: the bronze job (TODO 6.1)

What the producer delivers to the `landing` bucket, and what the pipeline may rely on. The
events are the REES46 source rows (profiled in TODO 4.2), replayed as if they happened now.
`LANDING_EVENT_SCHEMA` in `src/sales_pipeline/schemas.py` is this table in code;
`tests/test_schemas.py` fails if the two disagree.

## Layout

```
s3://landing/events/date=YYYY-MM-DD/hour=HH/batch-<YYYYMMDDTHHMMSSZ>-<NNNNNN>.jsonl.gz
```

- One object per **batch**: gzipped JSON Lines, UTF-8, one event (a JSON object) per line.
- `date` / `hour` and the timestamp in the name are the batch's `sent_at` (UTC): the layout
  follows **arrival time**, not event time. `NNNNNN` is the producer's batch counter.
- A batch is written every `PRODUCER_FLUSH_INTERVAL_SECONDS` (default 60; none
  when no event is due).

## Fields

Every field is present in every event; an unknown value is JSON `null`, never a missing key.
The pipeline checks these rules on every event (`src/sales_pipeline/quality/checks.py`): an
event that breaks one goes to a quarantine table (`s3a://quarantine/events`) instead of silver.

| Field | Spark type | Nullable | JSON | Rule |
|---|---|---|---|---|
| `event_id` | `string` | no | string | `<source month>:<line>`, e.g. `2019-Oct:17` (line of the source file, header excluded: 1 = the first data line). Unique per source row; the same when an event is re-sent |
| `event_time` | `timestamp` | no | string | ISO-8601 UTC, milliseconds (`2026-12-10T15:39:51.250Z`). The source time shifted into the replay: `replay_start + (source_time - source_start) / SPEEDUP` (`PRODUCER_SPEEDUP`, default 1 = real time). A producer restart starts a new replay clock at the next event: `event_time` jumps over the downtime |
| `event_type` | `string` | no | string | `view`, `cart`, `remove_from_cart`, `purchase` |
| `product_id` | `bigint` | no | number | integer |
| `category_id` | `bigint` | no | number | integer, up to ~2.1e18: beyond 2^53, so readers that parse JSON numbers as doubles (JavaScript, pandas defaults) lose digits; Spark reads it exactly as `bigint` |
| `category_code` | `string` | yes | string | lowercase levels separated by dots (`electronics.smartphone`) |
| `brand` | `string` | yes | string | lowercase |
| `price` | `decimal(10,2)` | no | number | >= 0, at most 2 decimals (`130.76`, `130.7`) |
| `user_id` | `bigint` | no | number | integer |
| `user_session` | `string` | yes | string | lowercase UUID |
| `sent_at` | `timestamp` | no | string | ISO-8601 UTC, milliseconds: when the producer wrote the batch, the same for all its events; `>= event_time` |

Example (one line, wrapped here):

```json
{"event_id": "2019-Oct:17", "event_time": "2026-12-10T15:39:51.250Z", "event_type": "view",
 "product_id": 1004856, "category_id": 2053013555631882655,
 "category_code": "electronics.smartphone", "brand": "samsung", "price": 130.76,
 "user_id": 543272936, "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
 "sent_at": "2026-12-10T15:40:00.000Z"}
```

## Delivery guarantees

- **Atomic batches.** Each batch is a single `PutObject`: a reader sees all of it or nothing.
  Objects are never modified after they are written.
- **At least once.** A batch may arrive more than once (e.g. the producer crashed after the
  upload but before saving its position): under a new object name, with the same `event_id`s.
  Deduplicate by `event_id`.
- **Order.** Within a batch, events are in `event_time` order, and batches follow each other in
  `event_time` order, except re-sent batches and late events (below).
- **Latency.** An event lands at most one flush interval after its `event_time` (plus the
  upload time; more only if building a batch takes longer than the interval), except late events.
- **Retention.** Landing objects expire `LANDING_RETENTION_DAYS` (default 7) days after they
  were written, rounded up to the next midnight UTC (a lifecycle rule on the bucket, TODO 5.8;
  each object's `x-amz-expiration` header says when): bronze must ingest them before that.

## Known data issues

From the source (profile of TODO 4.2, Oct-Dec 2019, 177,493,621 rows):

- **Exact duplicates:** 242,858 extra copies of 138,636 rows (0.14%), up to 82 copies of one row.
  They are different source rows, so each copy has **its own `event_id`**: deduplicating by
  `event_id` keeps them; only a hash of the other fields finds them (TODO 6.2).
- **Nulls:** `category_code` 23.95%, `brand` 13.21%, `user_session` 33 events.
- **Zero prices:** 313,903 views and 5,945 carts have `price` 0.00; purchases never do.
  The maximum is 2,574.07 for every event type (looks like a cap in the source).
- **`remove_from_cart` never occurs,** although the dataset's description lists it.
- **December reclassifies the products** (found in TODO 4.4): of the 172,388 products seen both
  before and in December, 103,974 (60%) get another `category_id` / `category_code` in December,
  while October and November agree on every product. Many changes are absurd (headphones become
  `sport.bicycle`, a 125.87 phone `appliances.kitchen.refrigerators`), others give a code to products
  that had none. Don't trust the events' category for December: the ERP's `products.category_id`
  (the first category seen) is the product's category for analyses.
- **Bot-like activity and skew:** the top user has 61,845 events, the top session 5,065; the
  top product is in 1.0% of all events.

Planned, not injected yet (TODO 5.7, deferred): issues added on purpose by the producer, each at a
configurable rate:

- **Re-sent batches** (duplicates with the same `event_id`s).
- **Late events:** an `event_time` well before the batch's `sent_at`.
- **Malformed values,** breaking the rules above (e.g. `"price": "12,50"`). Spark's JSON reader
  silently coerces that into `1250.00`, so it is caught on the raw line (TODO 6.1 / 6.4).

## Changes

Adding a nullable field is a compatible change (a new minor version of this document).
Anything else (renaming, removing, changing a type or a rule) is a new major version, written
under a new prefix (`events-v2/`) so old and new events never mix.

---

# Data contract: ERP database

**Version 1** · producer: `build-erp`, `sources/erp/` (TODO 4.4) · consumer: the ERP ingestion (TODO 6.1b)

The simulated ERP: what the events never carry (costs, suppliers, weights, the carrier's
prices). A SQLite file, `data/source/erp/erp.db`, read through JDBC (driver `sqlite-jdbc`,
URL `jdbc:sqlite:<path>`). Its schema (`SCHEMA_SQL` in `sources/erp/src/simulated_erp/database.py`) is the
source of truth for types and keys; this section explains it.

## Tables

`categories`: one row per `category_id` products are first seen with (1,141).

| Column | SQLite type | Null | Meaning |
|---|---|---|---|
| `category_id` | `BIGINT` PK | no | the events' `category_id` |
| `category_code` | `TEXT` | yes | the events' code (`electronics.smartphone`): the most frequent code its products were first seen with, nulls ignored, so a category whose events often come without a code still has one (checked in TODO 6.2b: 21% of the October events replayed so far have no code of their own but get the ERP's); null for 319 categories never seen with a code |
| `department` | `TEXT` | no | the code's top level, `unknown` without a code |
| `margin_min`, `margin_max` | `REAL` | no | target gross margin range of its products (fractions: 0.08 = 8%) |
| `weight_min_kg`, `weight_max_kg` | `REAL` | no | typical weight range of its products |
| `density_kg_per_l` | `REAL` | no | packed density: low means big light boxes (TVs, pillows, sofas) |

`suppliers`: 50 rows.

| Column | SQLite type | Null | Meaning |
|---|---|---|---|
| `supplier_id` | `INTEGER` PK | no | 1 to 50 |
| `name` | `TEXT` unique | no | |
| `country` | `TEXT` | no | |

`products`: one row per `product_id` seen in the events (239,718).

| Column | SQLite type | Null | Meaning |
|---|---|---|---|
| `product_id` | `BIGINT` PK | no | the events' `product_id` |
| `category_id` | `BIGINT` FK | no | the first category it was seen with in the events (December's reclassification, below, ignored for products seen before) |
| `brand` | `TEXT` | yes | its most frequent brand in the events |
| `supplier_id` | `INTEGER` FK | no | one brand, one supplier |
| `unit_cost` | `NUMERIC(10,2)` | no | what the store pays per unit: `list price x (1 - margin)`, the list price being the highest price seen in the events. 0 when the product was only ever seen at price 0 |
| `weight_kg` | `REAL` | no | inside its category's range, to the gram |
| `length_cm`, `width_cm`, `height_cm` | `REAL` | no | the package, `length >= width` |
| `updated_at` | `TEXT` | no | `yyyy-MM-dd HH:mm:ss`; `2019-09-30 00:00:00` for every row (the ERP never changes yet) |

`shipping_rates`: the carrier's price per shipment, by billable weight bracket `[min_kg, max_kg)`.

| Column | SQLite type | Null | Meaning |
|---|---|---|---|
| `min_kg` | `REAL` PK | no | inclusive; the brackets are contiguous from 0 |
| `max_kg` | `REAL` | no | exclusive |
| `cost` | `NUMERIC(10,2)` | no | |

**Billable weight** = `max(weight_kg, length_cm x width_cm x height_cm / 5000)`: carriers charge
a big light box by its volume. The shipping cost of a unit is the `cost` of the bracket its
billable weight falls in.

## Guarantees and gotchas

- **Deterministic:** rebuilding from the same source files gives the same rows (values are
  drawn from hashes of the keys, see `simulated_erp/tables.py`).
- **Foreign keys are declared but not enforced** by SQLite unless a connection enables them
  (Spark's don't): the build checks them with `PRAGMA foreign_key_check`.
- **Types through JDBC:** `INTEGER` reaches Spark as a 32-bit `int` (so ids that may exceed it
  are `BIGINT`); `BIGINT` arrives as `decimal(20,0)` (sqlite-jdbc reports it unsigned) unless
  the reader sets `customSchema` (the pipeline does: `sales_pipeline.sources.read_erp_table`);
  `NUMERIC(10,2)` is stored by SQLite as a float but read by Spark as `decimal(10,2)`;
  `updated_at` is text (parse it on read).
- **Read-only consumers:** the pipeline opens the file read-only (sqlite-jdbc `open_mode=1`).
- **Static for now:** the ERP never changes after it is built. Updates over time are a
  suggestion in `TODO.md` (incremental ingestion by `updated_at`, SCD2 on costs).
