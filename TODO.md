# TODO: production-readiness roadmap

Roadmap to turn this project from "a notebook disguised as scripts" into a PySpark pipeline that looks and behaves like a real big data project.

**How to use this file**
- Steps are in the suggested implementation order; each one builds on the previous ones.
- Every numbered substep (`2.1`, `2.2`, ...) is meant to be **one commit**: small enough to review and study before moving on.
- If a substep turns out bigger than expected, split it here first, then implement.
- Tick the checkbox in the same commit that completes the substep.

---

## Step 1: Repo hygiene

- [x] **1.1** Replace `black` + `isort` (currently runtime deps) with `ruff` as a dev dependency (`uv add --dev ruff`), configured in `pyproject.toml`
- [x] **1.2** Run `ruff format` + `ruff check --fix` over the existing code (formatting-only commit, no logic changes)
- [x] **1.3** Rename the project in `pyproject.toml` (currently `test-local-spark`) and write a real `description`
- [x] **1.4** Write `README.md` (currently empty): goal, devcontainer setup, how to generate data, how to run the jobs

## Step 2: Project structure

Pure refactor: **the behavior stays the same** (same data generated, same analyses printed). New behavior comes in later steps.

Target layout:
```
src/sales_pipeline/
  __init__.py
  config.py         # settings from env vars
  spark.py          # build_spark()
  schemas.py        # explicit StructTypes
  logging_setup.py
  transforms/       # pure functions: DataFrame -> DataFrame
  quality/          # data quality checks (used from Step 6)
  jobs/             # entrypoints: one main() per job
tests/
data/               # all generated/landed data (gitignored)
```

- [x] **2.1** Folder skeleton only: `src/sales_pipeline/` with `transforms/`, `quality/`, `jobs/` (empty `__init__.py` in Python packages), `tests/` and `data/` with `.gitkeep`. Old scripts untouched.
- [x] **2.2** Make `sales_pipeline` an installable package (build backend + src layout in `pyproject.toml`), so `uv sync` installs it and `uv run python -c "import sales_pipeline"` works
- [x] **2.3** `schemas.py`: explicit `StructType` for the **current** flat sales schema (what `generate_data.py` writes today)
- [x] **2.4** `config.py`: settings dataclass read from env vars with defaults (data paths under `data/` until the lake moves to S3 in Step 5, app name, driver memory); update `.gitignore` for `data/`
- [x] **2.5** `spark.py`: `build_spark(app_name)` **without a hardcoded `.master()`**; local mode only as a configurable default
- [x] **2.6** `logging_setup.py`: standard `logging` configuration (format, level from env) to replace `print`
- [x] **2.7** Move the generator to `jobs/generate_data.py`: `main()`, `argparse` (`--rows`, `--output`, `--rows-per-partition`), using config/spark/logging; delete `src/generate_data.py`
- [x] **2.8** Extract the 5 analyses from `transform_data.py` into `transforms/sales_analytics.py` as pure functions (`DataFrame -> DataFrame`, no I/O, no `show()`)
- [x] **2.9** Move the transform script to `jobs/analyze_sales.py`: `main()`, `argparse`, logging; replace the blocking `input()` with an opt-in `--keep-ui` flag; delete `src/transform_data.py`
- [x] **2.10** Update `README.md` and `CLAUDE.md` with the new layout and commands
- [x] **2.11** (2026-12-16, during Step 6) Layout by layer and table: `jobs/<layer>/<table>.py` builds `s3a://<layer>/<table>` (`ingest_bronze` -> `jobs/bronze/events.py`, `ingest_erp` -> `jobs/bronze/erp.py`, `build_silver_events` -> `jobs/silver/events.py`, `build_silver_sessions` -> `jobs/silver/sessions.py`; scheduler names `<layer>.<table>`), and the tools run by hand (`check_lake`, `profile_source`) out of `jobs/` into `tools/`, each with its own code (the profiling functions, the REES46 CSV reader and schema left `transforms/`, `sources.py` and `schemas.py`). Behavior unchanged

## Step 3: Tests

- [x] **3.1** Add `pytest` + `chispa` as dev deps; `tests/conftest.py` with a session-scoped `SparkSession` fixture (`local[1]`, low shuffle partitions); one smoke test
- [x] **3.2** Unit tests for each function in `transforms/sales_analytics.py` using small hand-built DataFrames

## Step 4: A real, big dataset

Goal: replace the small synthetic flat dataset with a **real, big public dataset**, understood (profiled) and described (data contract) before any pipeline is built on it; plus a small simulated ERP database (4.4) with the costs the events don't carry, to enrich gold.

**The dataset: REES46 "eCommerce behavior data from multi category store"** (Open CDP project; [Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store); the publisher also hosts one `.csv.gz` per month at `https://data.rees46.com/datasets/marketplace/`, which is what 4.1 downloads). Events of a large online store: `event_time`, `event_type` (`view`, `cart`, `remove_from_cart`, `purchase`), `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, `user_session`. We use **Oct-Dec 2019**, measured in 4.1 (data lines, header excluded; 4.2 confirms them as rows):

| File | Gzipped | CSV | Lines |
|---|---|---|---|
| `2019-Oct.csv.gz` | 1.74 GB | 5.67 GB | 42,448,764 |
| `2019-Nov.csv.gz` | 2.89 GB | 9.01 GB | 67,501,979 |
| `2019-Dec.csv.gz` | 2.95 GB | 9.36 GB | 67,542,878 |
| **Total** | **7.58 GB** | **24.03 GB** | **177,493,621** |

The publisher has more months (to Apr 2020, ~285M events in all); three are plenty and keep things simple. Reported by third parties: it contains fully identical duplicate rows. Chosen over NYC Taxi because it is e-commerce (closest to the sales theme) and already an event stream with timestamps, so replaying it as a live source (Step 5) is natural.

The source files live outside the lake (`data/source/rees46/`, gitignored): they play the source system's database.

Substeps:
- [x] **4.1** Get the dataset: a small download script (`scripts/download_rees46.py`) fetching the Oct, Nov and Dec 2019 files into `data/source/rees46/`, idempotent (skips files already there) and with a size / checksum check. Start with one month if disk or time is short
- [x] **4.2** **Profile it with Spark** (`jobs/profile_source.py`): row counts per file and event type, time range and whether the files are sorted by `event_time`, nulls per column (`brand`, `category_code`, `user_session`), exact duplicate rows, price distribution (zeros, outliers), distinct users / products / sessions, skew (top users and products). Findings go into the contract (4.3)

  Findings (run of 2026-12-10, Oct-Dec 2019):
  - **177,493,621 rows** = the line counts of 4.1 (no multi-line fields). Every line well formed, header as expected.
  - **Each file is sorted by `event_time`** (0 out-of-order seconds) and the months don't overlap: the producer can read the files one after the other, no sorting needed. `event_time` always `yyyy-MM-dd HH:mm:ss UTC`, 1-second resolution.
  - **Event types: only `view` (167.3M), `cart` (7.35M), `purchase` (2.82M)**. `remove_from_cart` never occurs, although the dataset's description lists it.
  - **Nulls:** `category_code` 23.95%, `brand` 13.21%, `user_session` 33 rows; every other column always set. **Invalid values: none** (ids are integers, prices `\d+\.\d{2}`, sessions UUIDs).
  - **Exact duplicate rows:** 138,636 rows have copies, 242,858 extra copies in all (0.14%), up to 82 copies of one row.
  - **Price:** 0.00 to 2,574.07 (the same max for every event type: looks like a cap); median ~170. Zero prices: 313,903 views and 5,945 carts, **no purchase**.
  - **Distinct (approx.):** 7.85M users, 242.6K products, 37.3M sessions, 1,133 categories, 132 category codes, 4,968 brands.
  - **Skew:** the top product holds 1.0% of all events, the top 10 ~6.2%; the top user 61,845 events (bot-like), the top session 5,065 events.
  - **December reclassifies the products** (found later, in 4.4: profiling looked at columns, not at each product over time): 60% of the products seen before December (103,974 of 172,388) get another category in December, often absurd (headphones → bicycle, a phone → refrigerator); October and November agree on every product. The product's category for analyses comes from the ERP (first category seen), not from the events.
  - **Cost:** 91 min (16 cores, 8 GB container): reading the 3 `.csv.gz` once and caching them 32 min, exact duplicates 30 min (two task retries after `OutOfMemoryError` on the 4 GB driver heap). One-off by design: the bronze layer (Step 6) turns the source into Parquet once.
- [x] **4.3** **Data contract** (`docs/data-contract.md`) for the events as the producer will deliver them to `landing` (Step 5): fields, types, nullability, allowed values, what the producer adds (e.g. an `event_id` and the replay timestamps), the landing layout (`s3://landing/events/date=.../hour=.../batch-...jsonl.gz`, by arrival time), delivery guarantees and known data issues (from 4.2). `schemas.py`: the explicit `StructType` of the landing events, checked against the contract's table by a test
- [x] **4.4** **A second source: the ERP database** (simulated). The events say what was bought and for how much, never what it cost or weighed: like in a real company, that lives in another system. A SQLite file, `data/source/erp/erp.db` (the "ERP"), with four small tables, built once by a deterministic Spark job (`build-erp`, now in `sources/erp/`) from the categories and products seen in the events:
  - `categories` (one row per `category_id`, 1,141): `category_id`, `category_code`, `department` (its top level, `unknown` for the 24% without a code), the **target margin range**, the **typical weight range** and the packed density of its products (e.g. smartphones: margin 5-12%, 0.15-0.25 kg; refrigerators: margin 15-25%, 50-90 kg), from the most specific matching rule of a short list of prefixes. The products below draw their values inside these ranges;
  - `suppliers` (~50): `supplier_id`, `name`, `country`;
  - `products` (one row per product, 239,718): `product_id`, `category_id`, `brand`, `supplier_id`, `unit_cost`, `weight_kg`, `length_cm`, `width_cm`, `height_cm`, `updated_at`. Margin and weight drawn inside the category's ranges from a hash of `product_id`, dimensions consistent with the weight; `unit_cost = list price x (1 - margin)`, the list price being the highest price seen (discounts then eat into the margin); the supplier from a hash of the brand (one brand, one supplier). Category: the first one the product was seen with (December reclassifies most products, see the 4.2 findings); brand: its most frequent one;
  - `shipping_rates`, the carrier's price table: `min_kg`, `max_kg`, `cost` per weight bracket (e.g. 0-1 kg, 1-5 kg, 5-15 kg, ...). A shipment is charged by its **billable weight**: the larger of the real weight and the volumetric weight (`length x width x height / 5000`), so a big light box pays like a heavy one.

  Deterministic (hashes, no random state to save): re-running gives the same database. Written with Spark's JDBC writer: the `sqlite-jdbc` jar is baked into the image like the s3a jars, and `coalesce(1)` before writing because SQLite allows a single writer. Documented as a second section of `docs/data-contract.md`. Keep it small: four tables, no update logic (see Suggestions)

## Step 5: Object storage + the dataset replayed as a live source

Goal: the lake in **RustFS** (S3-compatible object storage, like real lakes on S3 / ADLS / GCS) and a small Docker service that **replays** the dataset into the landing zone as if the events were happening now, simulating a source system pushing new records.

Design decisions (revisit when starting each substep):
- **Object storage from the start.** One bucket per layer: `landing`, `bronze`, `silver`, `gold`.
- **Only what the producer sends reaches `landing`**; the full source files can also be bulk-loaded into bronze for history (Step 8).
- **The producer stays small** (a few dozen lines of logic, no Spark): read the source in `event_time` order, shift the timestamps to "now" (optionally faster than real time), write a gzipped JSON Lines batch every N seconds, remember how far it got. The dataset is the data: no generation logic.
- **Pluggable sink**: S3 (RustFS) now, Kafka in Step 11.

Substeps:
- [x] **5.1** Make Docker usable from the devcontainer (`docker-outside-of-docker` feature), so compose can be driven from inside it
- [x] **5.2** `docker-compose.yml` with `rustfs` + a one-shot `storage-init` (aws-cli) creating the buckets. Pinned subnet and free host ports (see "Docker on this machine" in `CLAUDE.md`); data in a named Docker volume. The compose of `D:\bigdata-context-experiments` is a working reference
- [x] **5.3** Devcontainer ↔ RustFS connectivity (join the compose network or go through `host.docker.internal`); endpoint and credentials in `config.py` via env vars
- [x] **5.4** Spark ↔ S3 via `s3a://`: `hadoop-aws` + AWS SDK bundle jars **matching the Hadoop version bundled with PySpark 4.2**, `fs.s3a.endpoint`, `fs.s3a.path.style.access=true`, SSL off, in `build_spark()`; smoke test (write + read + list). RustFS is a young project and `s3a` relies on multipart uploads and the S3A committers; SeaweedFS is the fallback if this fails
- [x] **5.5** **Replay producer** (`rees46-producer`, a package of its own in `sources/producer/` since the workspace refactor; no Spark, boto3): read the source files in `event_time` order, shift the timestamps so the replay starts "now" (`PRODUCER_SPEEDUP`: 1 = real time), write a gzipped JSON Lines batch to `landing` every `PRODUCER_FLUSH_INTERVAL_SECONDS` (one atomic `PutObject` per batch), keep its position (file + line + batch counter, `data/producer/state.json`) so a restart continues instead of starting over, stop cleanly on `SIGTERM` / `SIGINT`. Tests with tiny sample files and a fake clock

  Checked on RustFS (600x, a batch every 5 s): 1,263,005 events in 19 objects, across a `docker stop` and a restart; read back by Spark with `LANDING_EVENT_SCHEMA` (FAILFAST), every field equal to its source row, no gap or duplicate in the `event_id`s, latency (`sent_at - event_time`) at most the flush interval. Throughput ~25K events/s, so a high speedup with a long interval makes big batches (rate x speedup x interval events). A restart re-anchors the replay clock: the downtime is skipped, so `event_time` jumps forward across it
- [x] **5.5b** Refactor (unplanned, asked for after 5.5): the simulated source systems out of the pipeline package, into a **uv workspace**: `sources/producer` (`rees46-producer`, boto3, `PRODUCER_*` settings) and `sources/erp` (`simulated-erp`, pyspark, `build-erp`), each with its own `pyproject.toml` and tests; `sales_pipeline` keeps only the data platform, and neither source imports it. Behavior kept: the ERP rebuilt by the moved code is identical row by row
- [x] **5.6** `Dockerfile` + `producer` service in `docker-compose.yml` (env config, `restart: on-failure` (the producer exits 0 when the source is exhausted: `unless-stopped` would restart it in a loop), depends on `storage-init`, the source files mounted read-only, a named volume for its position: `PRODUCER_SOURCE_DIR` / `PRODUCER_STATE_PATH` point at the mounts, `PRODUCER_LAKE_ENDPOINT=http://rustfs:9000`). The command is the console script itself (`rees46-producer`), not `uv run`, so `docker stop`'s SIGTERM reaches it once. The image installs only the producer's package (`uv sync --frozen --package rees46-producer --no-dev`): boto3, no pyspark

  Done: two-stage image (the final one has the venv, not uv), built from the repo root with an allowlist `.dockerignore`; non-root; the source mounted with the long bind syntax (`${LOCAL_WORKSPACE_FOLDER:-.}`: works from the Windows host and from a Linux client such as the devcontainer). Checked through compose at 600x: stop / start resume from the volume; RustFS stopped for 25 s -> boto3 gave up after ~30 s, exit 1, Docker restarted it, it resumed when the lake was back; the 1,245,594 events in landing: contiguous `event_id`s, no duplicate, latency <= the interval
- [ ] **5.7** _(Deferred on 2026-12-11: worth it once bronze / silver exist to face the issues; come back before Step 8.)_ A few injected data issues on top of the dataset's own (which already has duplicates and nulls), each with a configurable rate: re-sent batches (duplicates), late events (an old `event_time` arriving now), a malformed value now and then (e.g. a price as `"12,50"`). Material for bronze / quality / incremental (Steps 6-8); keep it small
- [x] **5.8** Storage guard: a lifecycle rule expiring old objects in the `landing` bucket (a continuous producer fills the disk)

  Done in `storage-init` (`put-bucket-lifecycle-configuration`, re-applied on every `up`): objects expire `LANDING_RETENTION_DAYS` (default 7) days after they are written. RustFS 1.0.6 supports it, checked on a scratch bucket: the rule reads back, each object gets its `x-amz-expiration` date (written on Dec 11, 7 days -> Dec 19 00:00 UTC: rounded up to midnight, as on AWS), and a rule with a date in the past deleted its objects within ~15 s while the others stayed. An invalid value (0 days) fails `storage-init`, so the producer doesn't start
- [x] **5.9** Docs: README (how to download, start the stack and the producer) and `CLAUDE.md`. README got a quick start (download, build the ERP, `docker compose up -d`, follow the producer) and the lake-only command; found on the way: started before the download, the producer exited 0 and stayed stopped, so now it fails until the files are there (Docker restarts it)

## Step 6: Layered pipeline (medallion) with persisted output

- [x] **6.1** **bronze** (`jobs/ingest_bronze.py`): read the landing JSON from `s3a://landing/events/` with the explicit schema, `PERMISSIVE` mode keeping corrupt records, keep the raw event line (fields the schema doesn't know yet are not lost; and money must be validated on the raw text, because Spark silently coerces `"12,50"` into `1250.00`, verified on PySpark 4.2: see "Spark guidelines" in `CLAUDE.md`), add `_ingested_at` and `_source_file` (`_metadata.file_path`), write as Parquet partitioned by ingestion date. Note: reading `landing/events/` makes Spark add `date` / `hour` columns from the `date=.../hour=...` folders (partition discovery), even with an explicit schema: they are the **arrival** partition, keep them under clear names (e.g. `_landing_date`, `_landing_hour`)

  Done, with two changes to the plan: partitioned by **arrival day** (`_landing_date`), not ingestion date, so a re-run rewrites the same partitions (dynamic partition overwrite) instead of adding a copy; and each run re-reads the last `--days` arrival days (default 2, today and yesterday) instead of tracking files (that is Step 8). Read as text + `from_json` (not the JSON reader), so every line keeps its raw text, plus `_is_corrupt`. Verified on RustFS: 415,824 events -> bronze identical to landing (raw lines and parsed fields, `exceptAll` both ways), one Parquet file per day, ~40 s; a re-run replaced the day's file (no duplicates); a cut-off line kept its row (`_is_corrupt`), `"12,50"` became 1250.00 unflagged (6.4 must check `_raw`), an unknown field stayed in `_raw`; a day deleted from landing (as if expired) kept its bronze partition
- [x] **6.1b** **bronze ERP** (`jobs/ingest_erp.py`): a daily full snapshot of each ERP table (4.4) read with Spark JDBC (`spark.read.jdbc`), written to `bronze/erp/<table>/_snapshot_date=.../` as Parquet. Pull-based ingestion: Spark reads the database directly, nothing goes through `landing`. One reader function for every table (`read_erp_table(spark, settings, table)`, the job loops over the table names), not a repository class per table: repositories belong to the application that owns the database (the ERP), while a data platform reads whole tables in bulk and in parallel. Scheduled daily by 10.5. Keeping every snapshot answers "what did this cost on day X". Try a partitioned JDBC read (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`) on `products`

  Done: `read_erp_table(spark, db_path, table)` in `sources.py`, read-only connection (`open_mode=1`: a write is refused with `SQLITE_READONLY`), `products` read in 4 partitions. Found on the way: the ERP's `BIGINT` ids arrive as `decimal(20,0)` (the driver reports them unsigned), fixed with the JDBC option `customSchema`; the partitioned read splits the id *range* evenly, not the rows (130K / 64K / 4K / 41K rows, ids aren't evenly spread); on an empty table the bounds query returns NULLs, and a first column of untyped NULLs even fails inside sqlite-jdbc. Verified: the four tables in bronze equal the SQLite ones (`exceptAll` both ways), one file per table per day across re-runs, ~35 s in all, `erp.db` unchanged (SHA-256). The bronze write moved to a shared helper, `lake.overwrite_partitions` (also used by 6.1)
- [x] **6.1c** **Early scheduler** (a reduced 10.5, pulled forward on 2026-12-11 to watch bronze fill up on its own): a `scheduler` service in the compose running APScheduler (`src/sales_pipeline/orchestration/`: `jobs.py` says which jobs run and when, `scheduler.py` builds and runs the scheduler), each job's cron (UTC) in its definition: `ingest_bronze` at `*/5 * * * *`, `ingest_erp` at `0 3 * * *`, both also at startup, all under the same `default_args`; each run a separate process, one at a time (`max_workers=1`: two local Spark sessions would need twice the memory), `max_instances=1` + `coalesce`. It reuses the devcontainer image (Java + jars) with the repo mounted read-only and the venv in a volume, Spark in local mode, `mem_limit: 6g`; 10.5 replaces that with `spark-submit` to the cluster

  Checked with the producer at 60x and bronze every minute: runs at startup and on cadence, the bronze run due while the ERP ran waited for it, a run during a lake outage failed (exit 1, logged as ERROR) and the next one succeeded, bronze equal to landing at the end (474,751 events). `docker compose stop` first killed a running job (exit 137, Docker's 10 s); with `stop_grace_period: 2m` the scheduler stops scheduling, lets the running job finish, then exits 0
- [x] **6.2** **silver events**, split in two on 2026-12-14 (too much for one commit):
  - [x] **6.2a** the base (`jobs/build_silver_events.py`): the valid bronze rows, typed (the types come from bronze's parse: `event_time` timestamp, `price` decimal), deduplicated (re-sent events by `event_id`; the dataset's own identical rows by all their fields), written to `s3a://silver/events` partitioned by **event day** (`event_date`); idempotent like bronze (a window of recent days, dynamic partition overwrite); scheduled hourly

    Done: `transforms/silver.py` keeps the usable rows (not corrupt, with `event_id` and `event_time`; the others wait for the quarantine of 6.5), then one row per `event_id` and one per content (all fields but `event_id` / `sent_at`), the first delivered (`row_number()` over a window, deterministic, unlike `dropDuplicates`). Content compared field by field, not hashed: exact, and nothing to store yet. The dedup by `event_id` is not redundant: a producer restart re-sends events with a new `event_time` (found by a planted bug the first tests missed). Each run rebuilds the last `--days` (2) event days from bronze's arrival days since the first one (`sent_at >= event_time`, so a day is complete) and writes only those days (an older day's event arriving after midnight would otherwise replace its day with a part of it). `build_spark` now pins the session time zone to UTC (the day of a timestamp depends on it). Verified on RustFS over the bronze of 6.1c: 474,751 bronze rows -> 474,477 events (274 source duplicates), equal to bronze's distinct contents both ways, every row a real bronze row, one file per day, a re-run identical; a landing batch copied under a new name (63,652 re-sent events) -> bronze with 63,652 repeated `event_id`s, silver with the same events. A byte copy has the original's `sent_at`, so the tie went to the file name (deterministic, not "first delivered"): a real re-send is a new batch with a later `sent_at`
  - [x] **6.2b** enrichment: the product's category from the ERP's `products` (master data, the latest snapshot in bronze) instead of the event's own, scrambled in December (4.2 findings); split `category_code` (`electronics.smartphone`) into category levels; normalize empty brands / categories; hash `user_id` (treat it as personal data)

    Done in the same job (`enrich_events` after `to_silver_events`): the category (`category_id` and its `category_code`) of the latest ERP snapshot in bronze, a broadcast join on `product_id`; a product the ERP doesn't know keeps the event's own category, but an ERP category without a code stays without one (no `coalesce` with the event's code); `category_l1`..`category_l4` (the deepest ERP code has 4 levels, `electronics.audio.music_tools.piano`), via `try_element_at` (ANSI `element_at` raises past the end); brand and code trimmed, lowercase, null when empty (the producer already sends null, so a guard for 5.7); `user_id` replaced by `user_hash` = sha256(salt + id), the salt a secret setting (`SALES_PIPELINE_USER_HASH_SALT`), since the ids are few enough to hash them all. The schema changed (no `user_id`), so the existing silver was deleted and rebuilt: plain Parquet has no schema evolution (Step 7). Verified on RustFS (rebuilt from the bronze of 6.1c): 474,477 events as before, every one with the ERP's category (0 unknown products), the levels rebuild the code, no unclean text, 84,988 user ids -> 84,988 hashes (1:1), a sample equal to sha256 computed in Python, a re-run identical. Found: the events' own `category_id` always matched the ERP's (October), but 100,693 events (21%) came without a code and now have the ERP's one (the ERP picks a category's most frequent non-null code, see the contract). Without the `broadcast` hint Spark planned a sort-merge join: it estimated the products-categories join at 4.3 GB (size estimates multiply through joins without statistics)
- [x] **6.3** **silver sessions and purchases**: sessions from `user_session` (start, end, duration, events, did it buy), purchases as their own table (the "orders" of this dataset); window functions over each session's events. Split in two on 2026-12-14, after measuring October's sessions in the source: a `user_session` is not a visit (p50 63 s and p99 78 min, but 17,086 last over 24 h, up to 30 days, with gaps of up to 29 days between two events), so sessions are cut on 30 minutes of inactivity, the usual web analytics rule (October: 9,244,421 `user_session`s -> 9,437,480 visits, the longest 7.5 h, 2,928 crossing midnight; 1.5% of the purchases fall in a session's later visit); and a purchase is one product (only 76 pairs of purchases share a session and a second), so there are no baskets to group
  - [x] **6.3a** sessions (`jobs/build_silver_sessions.py`, from silver events): each user's events of a `user_session` (348 ids have more than one user) cut into visits where 30 minutes pass without an event (window functions: `lag` for the gap, a running `sum` of the "new visit" flags for the visit number); one row per visit: `user_session`, `user_hash`, start, end, duration, events, views / carts / removals / purchases, revenue, converted; written to `s3a://silver/sessions` partitioned by the start day (`session_date`), a window of recent days like the events, reading one day more so a visit crossing midnight is seen whole; scheduled hourly, after the events

    Done: `transforms/sessions.py` (`to_sessions`) and `jobs/build_silver_sessions.py` (`sessions_since`: the events from the day before the window, the visits started in the window), scheduled at :10 (10 minutes after the events job; cron has no "after that job", so a time gap stands in for the dependency). A visit's id is not its number in the session, which depends on how many older visits a run reads, but `session_id` = sha256 of user, session and first event's time. Revenue is 0, not null, without purchases (`coalesce` after the sum: a `0` inside the `when` widens the type to `decimal(22,2)`). Verified on the source (October 1-3 as silver events, 3.6M): the visits of the 3rd built by the job equal those computed from all three days (245,554, `exceptAll` both ways); without the margin day 69 came out wrong; every event of a visit falls in exactly one, purchases and revenue add up to the purchase events, the largest gap inside a visit is 1,797 s and the smallest between two visits of a session 1,801 s. On the stack: the scheduled run wrote 379 visits from 1,033 events (all of them counted, 10 purchases, the same revenue), one file per day, a re-run identical. The first planted bugs missed one (the window not split by user): the test's other user didn't fall into a gap of the first one's visit
  - [x] **6.3b** purchases (`jobs/silver/purchases.py`: one job per table since 2.11): `s3a://silver/purchases`, one row per purchase event (the order line: product, category, brand, price, user, by `event_date`), with its visit (the session's key) and what happened before it in the visit (window functions over the visit's events: seconds since the visit started, whether the product was viewed / carted before: 44% of October's purchases were carted first, 55% bought from a view)

    Done: `transforms/purchases.py` (`to_purchases`) and `jobs/silver/purchases.py` (`purchases_since`, the same window as the sessions: one event day more than it writes), scheduled at :10 with the sessions. Columns: the event's product, category and price fields, `user_hash`, `user_session`, `session_id`, `seconds_into_session`, `viewed_before`, `carted_before`, `event_date`. Each purchase gets its visit from `with_visits`, extracted from `to_sessions` (option B: the same `session_id` by construction, no dependency on the sessions table; the sessions stayed identical, 785,086 visits on October 1-3, `exceptAll` both ways against the previous version). "Before" is `max(event_type = ...)` over the visit's events of that product, framed up to the row before. A purchase without a session is kept, its visit's columns null. Verified on the source (October 1-3, purchases of the 3rd): the job equals a computation over all days (19,255, 0 differences; without the margin day 5 differ), each purchase's `session_id` is a visit, count and revenue per visit equal the sessions table's, `seconds_into_session` within its visit, and both flags equal the same question answered with a join (0 differences); 37.4% carted before, 99.6% viewed before. On the stack the first run, with no purchases yet, failed (exit 1): it wrote a table with no data files, and reading it back couldn't infer a Parquet schema; fixed by reading back with the schema written (the same read-back in the other jobs would fail the same way on an empty result: not fixed here). Then: 4 purchases, equal to the silver purchase events, matching the sessions, a re-run identical. Planted bugs: 18 of 18
- [x] **6.4** `quality/checks.py`: the rules of the data contract (4.3): unique keys, allowed `event_type` values, `price` >= 0 and a JSON number with at most 2 decimals (checked on the raw line), `event_time` in a sane range, required fields present; unit tests for each check. Split in two on 2026-12-17: the row rules gate what enters silver, the key checks look at the tables written. "A sane range" for `event_time` is the contract's own rule, never after its `sent_at`: a late event is valid (5.7), so there is no lower bound (an event arriving after its day has left the silver window is never written, but that is late data, 8.4, not quality)
  - [x] **6.4a** row rules over the bronze events (`quality/checks.py`): each row gets `_failures`, the names of the contract rules it breaks (corrupt line, a required field missing, an unknown `event_type`, a negative `price`, a `price` that is not a JSON number with at most 2 decimals on the raw line, `event_time` after `sent_at`); silver events keeps only the rows with none, replacing its own "usable" filter, and logs how many rows each rule left out (6.5 writes them to a quarantine table)

    Done: `quality/checks.py` (`event_rules`, `with_failures`, `failure_counts`): the required fields are the non-nullable ones of `LANDING_EVENT_SCHEMA` (one source for the contract); a corrupt row gets that reason alone (its nulls are unreadable, not missing); the price is checked on its token in `_raw` (a number with at most 2 decimals; `null` or no key is `missing_price`'s business); a late event is valid. `to_silver_events` keeps the rows with no failure; the job logs a warning per rule with its row count. Found on the stack: `read_bronze` filtered `event_time >= the first day`, which also dropped the rows without an `event_time` (a null comparison filters the row out), so an unreadable line never reached the checks; it now reads them too (they arrived in the window). Verified: October's first 3M source rows, written by the producer's own code into a local landing, give 0 failures and the same silver as the old filter (2,998,565 events, `exceptAll` both ways); all 104,339 distinct source prices, as the producer writes them, are well-formed. On the stack, a hand-made batch (a line per rule, plus a valid, a zero-price and a late one) went through the scheduled jobs: each line got exactly its rule, only the 3 valid ones reached silver (the late one in yesterday's partition), the log counted each rule, and the 2,072 real events had no failure. Planted bugs: 23 of 23
  - [x] **6.4b** unique keys of the silver tables after writing them (`event_id` in events and purchases, `session_id` in sessions): a duplicate fails the job (the table is wrong: someone must look), like dbt's `unique` test

    Done: `quality/checks.py` (`duplicate_keys`, `check_unique`, `DuplicateKeyError`), called by each silver job after its summary, on the days written read back; the job logs "Checked: <key> unique in the days written" or exits 1 with the table, the number of duplicated values and the first five. Only the days written are compared (a re-sent event that changed day is 7.3's). Verified on the stack: the scheduled runs passed (events, sessions, purchases); then, with a landing batch re-sent under a new name, silver events with its dedup removed (a planted bug, monkeypatched for one run) wrote the 772 re-sent events twice and failed (exit 1) naming them, and the correct job rewrote the days and passed; sessions and purchases with two rows written twice failed the same way and passed again once fixed. Planted bugs: 10 of 10
- [x] **6.5** Quarantine: rows that fail checks go to a quarantine table with the failure reason, without failing the job

  Done: `s3a://quarantine/events`, a bucket of its own (created by `storage-init`): the bronze event rows that break a rule, whole (raw line, parsed fields, lineage) with their `_failures`, partitioned by `_landing_date` (a broken row may have no event time). Not in `silver/`: the rows carry the `user_id` and the raw line, which silver keeps out. Written by the silver events job (`to_quarantine`, its second output: one check splits the rows), which now reads every row of the window's arrival days (`read_bronze`) and keeps silver's event days after (`events_since`): a quarantine rebuilt by arrival day from rows filtered by event time would drop, on the next run, a failed row that arrived after midnight with yesterday's time. The job logs the rows per rule from the quarantine read back. Not done: reprocessing fixed rows (5.7); a day whose rows all pass after a rule is relaxed keeps its old quarantined rows (dynamic overwrite replaces only the days written). Verified on the stack's data, frozen: silver identical to the previous job's (111,907 events, `exceptAll` both ways); every row of the arrival days read either passes or is quarantined (112,729 = 112,718 + 11), none in both; the quarantine has the 11 broken lines of two hand-made batches, each with its rule, including one with an event time 3 days old (arrived today: it was in neither table before) and a cut-off line without one. On the stack the job wrote it (one file per day) and a re-run gave the same rows. Planted bugs: 8 of 8
- [ ] **6.6** **gold** (`jobs/gold/<mart>.py`, one job per table): revenue by category / brand / day, top products, month-over-month growth by category, top customers (the analyses of the retired synthetic dataset, rebuilt on real data: see `transforms/sales_analytics.py` in the git history, e.g. the month-over-month growth with a window function), written as tables instead of `show()`
- [ ] **6.7** New gold marts:
  - [ ] conversion funnel view → cart → purchase, by category / brand / day
  - [ ] cart abandonment (carted, not bought in the session) and `remove_from_cart` rates
  - [ ] sessions: duration, events per session, conversion per session, hour-of-day / weekday patterns
  - [ ] price changes over time per product (the same product at different prices)
  - [ ] **profitability**, enriching purchases with the ERP (4.4 / 6.1b): gross profit per purchase (`price - unit_cost - shipping_cost`, the shipping cost from the bracket of the product's billable weight), margin by department / category / brand / supplier / day, supplier ranking, margin erosion when a product's price drops (its cost stays the same). Two kinds of join: purchases with small tables by key (watch `explain()` pick a broadcast join) and billable weight with the price brackets by range (`BETWEEN`: a non-equi join, planned differently)
- [ ] **6.8** `partitionBy` by date on silver / gold, and `repartition` by the partition column before writing to avoid the small files problem
- [ ] **6.9** Row count reconciliation between layers (in / out / quarantined), logged per run
- [x] **6.10** Retire the flat synthetic dataset: `jobs/generate_data.py`, `jobs/analyze_sales.py`, `SALES_SCHEMA`, `transforms/sales_analytics.py` and their tests. Done early (2026-12-10), before gold rebuilt its analyses: they stay in the git history as a reference

## Step 7: Table format (Delta Lake or Iceberg)

- [ ] **7.1** Choose Delta Lake or Iceberg and **check compatibility with the PySpark 4.2** in `uv.lock`; add the dependency and the session config
- [ ] **7.2** Migrate bronze / silver / gold to the chosen format
- [ ] **7.3** `MERGE` into silver: upsert by event key, so re-sent and re-processed events never duplicate (idempotent loads)
- [ ] **7.4** Time travel (read a previous version) and schema evolution (a new nullable field from the producer)
- [ ] **7.5** `OPTIMIZE` / compaction and `VACUUM`

## Step 8: Incremental processing

- [ ] **8.1** Bronze reads the landing zone incrementally with Structured Streaming (file source) + `trigger(availableNow=True)` and a checkpoint: each run only picks new files
- [ ] **8.2** Silver / gold receive `--date` (or a range) and reprocess only affected partitions
- [ ] **8.3** **Idempotent** jobs: running the same date twice gives the same result (dynamic partition overwrite or `MERGE`)
- [ ] **8.4** Late data: events with an old `event_time` update the right partitions (watermark / reprocessing window)
- [ ] **8.5** Backfill: bulk-load the full source files (~177M rows) into bronze in one batch job, and a command to (re)run silver / gold over a date range. The volume test of the project

## Step 9: Modeling and performance

- [ ] **9.1** Star schema from silver: `fact_events`, `fact_purchases` (with cost, shipping and gross profit from the ERP), `dim_product` (with its supplier, weight and dimensions), `dim_supplier`, `dim_category` (from the ERP's `categories`), `dim_user`, `dim_date`
- [ ] **9.2** SCD type 2 on `dim_product`: the same product shows up with different prices (and sometimes brand / category) over time
- [ ] **9.3** Broadcast joins with the small dimensions
- [ ] **9.4** Skew demo with the real skew of the data (the busiest users and products, found in 4.2): plain join vs AQE skew join (`spark.sql.adaptive.skewJoin.enabled`) vs manual salting, compared in the Spark UI
- [ ] **9.5** `cache()` / `persist()` where a DataFrame is reused across several actions
- [ ] **9.6** Tune `spark.sql.shuffle.partitions` and AQE configs, measuring before / after; read plans with `explain()`
- [ ] **9.7** S3A **magic committer** instead of the default rename-based commit: on S3 a "rename" is copy + delete per file, so write time grows with the file count (measured in 5.4: 1 file 5.4s, 4 files 7.7s, 16 files 20.0s for 1000 rows). Needs the `spark-hadoop-cloud` jar matching Spark 4.2 in the image; compare before / after

## Step 10: Infrastructure simulating production

- [ ] **10.1** Spark standalone cluster (1 master + 2 workers) in `docker-compose.yml`, on the same network as RustFS and with the `s3a` jars. The master UI defaults to port `8080`, which another stack on this machine already uses: map it to a free host port (see "Docker on this machine" in `CLAUDE.md`)
- [ ] **10.2** Package the pipeline as a wheel and run jobs with `spark-submit` against the cluster
- [ ] **10.3** Event log (`spark.eventLog.enabled`, stored in a bucket) + **History Server**
- [ ] **10.4** `Makefile` or `justfile` with the common commands (`up`, `download`, `produce`, `bronze`, `silver`, `gold`, `test`, `lint`)
- [ ] **10.5** **Scheduler** (a first version exists since 6.1c: grow it here with silver / gold and `spark-submit` to the cluster of 10.1, instead of local Spark in the devcontainer image): a `scheduler` service in `docker-compose.yml` running [APScheduler](https://apscheduler.readthedocs.io/), with the jobs on a cadence: the ERP snapshot (6.1b) daily (or hourly), bronze every few minutes, silver → gold hourly. Each run is a separate process (`python -m sales_pipeline.jobs.<job>`, later `spark-submit`), so a crashing job never takes the scheduler down; `max_instances=1` + `coalesce=True` so a slow run never overlaps the next one; one log line per run (job, start, duration, exit code). Chosen over Airflow / Dagster / Prefect: each is a whole extra stack (webserver, metadata database, workers) for a small project

## Step 11 (extra): Streaming with Kafka

- [ ] **11.1** Redpanda (or Kafka) in `docker-compose.yml`
- [ ] **11.2** `KafkaSink` in the replay producer (same events, different sink)
- [ ] **11.3** Structured Streaming from Kafka into bronze, with checkpointing
- [ ] **11.4** Near-real-time windowed aggregations with watermark (e.g. purchases and revenue per minute per category, live funnel)

---

## Suggestions to improve the project further

Not part of the roadmap: optional extras, considered overkill for now. Pick them up anytime.

- **pre-commit hooks**: run checks automatically before each `git commit` (trailing whitespace, end-of-file, yaml/toml syntax, large files, `ruff check --fix`, `ruff format`). Tip: run ruff as a `repo: local` hook (`uv run --frozen ruff`) so it uses the version pinned in `uv.lock`. The hook must be installed (`pre-commit install`) in the environment where commits are made (host vs devcontainer).
- **ERP changes over time**: a small script that now and then updates some rows of the ERP database (4.4: new costs, a product moving to another supplier, new carrier prices, setting `updated_at`). Material for incremental JDBC ingestion (only rows with `updated_at` after the last run) and for SCD type 2 on costs and suppliers (9.2).
- **CI with GitHub Actions**: on every push / pull request, run `ruff check` + `ruff format --check` and, once tests exist (Step 3), `pytest`. CI becomes really valuable once there are tests, since it guarantees nothing merges without them passing.