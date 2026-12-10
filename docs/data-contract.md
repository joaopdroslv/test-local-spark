# Data contract: landing events

**Version 1** · producer: the REES46 replay (TODO 5.5) · consumer: the bronze job (TODO 6.1)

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
- A batch is written every `FLUSH_INTERVAL_SECONDS` (none when there are no events).

## Fields

Every field is present in every event; an unknown value is JSON `null`, never a missing key.

| Field | Spark type | Nullable | JSON | Rule |
|---|---|---|---|---|
| `event_id` | `string` | no | string | `<source month>:<line>`, e.g. `2019-Oct:17` (line of the source file, header excluded). Unique per source row; the same when an event is re-sent |
| `event_time` | `timestamp` | no | string | ISO-8601 UTC, milliseconds (`2026-12-10T15:39:51.250Z`). The source time shifted into the replay: `replay_start + (source_time - source_start) / SPEEDUP` |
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
- **Latency.** An event lands at most `FLUSH_INTERVAL_SECONDS` after its `event_time` (plus the
  upload time), except late events.
- **Retention.** Landing objects expire after some days (TODO 5.8): bronze must ingest them
  before that.

## Known data issues

From the source (profile of TODO 4.2, Oct-Dec 2019, 177,493,621 rows):

- **Exact duplicates:** 242,858 extra copies of 138,636 rows (0.14%), up to 82 copies of one row.
  They are different source rows, so each copy has **its own `event_id`**: deduplicating by
  `event_id` keeps them; only a hash of the other fields finds them (TODO 6.2).
- **Nulls:** `category_code` 23.95%, `brand` 13.21%, `user_session` 33 events.
- **Zero prices:** 313,903 views and 5,945 carts have `price` 0.00; purchases never do.
  The maximum is 2,574.07 for every event type (looks like a cap in the source).
- **`remove_from_cart` never occurs,** although the dataset's description lists it.
- **Bot-like activity and skew:** the top user has 61,845 events, the top session 5,065; the
  top product is in 1.0% of all events.

Injected on purpose by the producer (TODO 5.7), each at a configurable rate:

- **Re-sent batches** (duplicates with the same `event_id`s).
- **Late events:** an `event_time` well before the batch's `sent_at`.
- **Malformed values,** breaking the rules above (e.g. `"price": "12,50"`). Spark's JSON reader
  silently coerces that into `1250.00`, so it is caught on the raw line (TODO 6.1 / 6.4).

## Changes

Adding a nullable field is a compatible change (a new minor version of this document).
Anything else (renaming, removing, changing a type or a rule) is a new major version, written
under a new prefix (`events-v2/`) so old and new events never mix.
