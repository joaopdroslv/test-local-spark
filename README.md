# sales-pipeline

A local PySpark pipeline evolved step by step toward production standards: layered lake (medallion), table formats, incremental processing, data quality, object storage and orchestration, all running on a single machine. Its source is a real e-commerce events dataset ([REES46](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store), Oct-Dec 2019, ~177 million events), replayed into the lake as if it were live.

It is a learning project: each improvement is a small, reviewable commit. The roadmap is in [`TODO.md`](TODO.md).

## Current state

The sources and the lake are in place (roadmap Steps 4-5): the REES46 events are downloaded, profiled with Spark and described by a [data contract](docs/data-contract.md), next to a simulated ERP database with product costs. The lake (RustFS) runs in Docker, and a producer service replays the events into its `landing` bucket as if they were happening now. The pipeline has started (Step 6): the landing events are ingested into a bronze table, and from it into silver: the events that pass the data contract's rules (data quality checks), each once, with the ERP's product categories, and the users' visits and purchases built from them. Gold sums the purchases up: sales per day, category and brand, each category's growth month over month, and each month's top products and customers. The ERP's tables are snapshotted into bronze too, and a scheduler service runs it all on a cadence. Next: more gold tables (funnel, sessions, profitability).

## Setup

PySpark 4.x needs Java 17+, so the project runs inside a **devcontainer** (Python 3.13 + OpenJDK 21 + [uv](https://docs.astral.sh/uv/)):

1. Open the folder in VS Code and choose **Reopen in Container** (after changes to `.devcontainer/`, run **Dev Containers: Rebuild Container**).
2. The container runs `uv sync --frozen --all-packages` on creation, installing the exact versions in `uv.lock` (the pipeline and the simulated source systems under `sources/`).
3. `docker` and `docker compose` work inside the container: they drive the host's Docker (Docker Desktop must be running).

## Quick start

From zero to events arriving in the lake, in the devcontainer:

```bash
uv run python scripts/download_rees46.py   # once: the source files (~7.6 GB)
uv run build-erp                           # once: the simulated ERP database (~10 min; needed from Step 6)
docker compose up -d                       # the lake (RustFS + buckets), the producer and the scheduler
docker compose logs -f producer            # a batch of events lands every minute
docker compose logs -f scheduler           # bronze is refreshed every 5 minutes, silver hourly, the ERP daily
```

The lake's console (http://localhost:9101, user `sales-pipeline`, password `sales-pipeline-secret`) shows the batches under `landing/events/`. `docker compose stop` pauses everything; `up -d` again continues where the replay was.

## Usage

Run from the repo root. Every job is a module of the `sales_pipeline` package and has `--help`:

```bash
uv run python -m sales_pipeline.jobs.<job>                                       # all cores
SALES_PIPELINE_SPARK_MASTER='local[4]' uv run python -m sales_pipeline.jobs.<job>   # 4 cores
```

While a job runs, the Spark UI is at http://localhost:4040.

## The dataset

The source data is the REES46 e-commerce events dataset (Oct-Dec 2019, ~177 million events). Download it once (~7.6 GB, gzipped CSV; 24 GB uncompressed) into `data/source/rees46/`:

```bash
uv run python scripts/download_rees46.py                    # all 3 months
uv run python scripts/download_rees46.py 2019-Oct.csv.gz    # just October (~1.7 GB)
```

Re-running skips files already downloaded; each download is checked against a pinned size and SHA-256.

To see what the data looks like (rows per file and event type, nulls, invalid values, duplicates, prices, skew), profile it with Spark:

```bash
uv run python -m sales_pipeline.tools.profile_source
```

It is a one-off check and a heavy one: ~1.5 h on 16 cores. Under Docker Desktop, reading tens of GB can fill the WSL2 VM's memory and starve Windows; running the job in a container with `--memory=8g` avoids it. The findings are recorded under 4.2 in `TODO.md`, and shaped into the [data contract](docs/data-contract.md) of the events the pipeline receives.

The events carry no costs, so a second source simulates the company's ERP: a SQLite database (`data/source/erp/erp.db`) with categories, suppliers, products (unit cost, weight, package dimensions) and the carrier's shipping prices, derived deterministically from the products seen in the events. Build it once after the download (it needs the SQLite JDBC driver baked into the devcontainer image: rebuild the container if it predates it):

```bash
uv run build-erp
```

## Infrastructure

`docker-compose.yml` runs the local data lake: [RustFS](https://github.com/rustfs/rustfs), an S3-compatible object store, with one bucket per layer (`landing`, `bronze`, `silver`, `gold`) plus `quarantine` (the rows that fail the data quality checks), created on start by a one-shot `storage-init` container, which also makes `landing` a buffer rather than an archive: its objects expire after `LANDING_RETENTION_DAYS` (default 7; bronze keeps the history). It also runs the producer that feeds the lake (below; download the dataset first) and the scheduler that runs the pipeline's jobs (see "The pipeline").

```bash
docker compose up -d                # start (from the host or from the devcontainer)
docker compose up -d storage-init   # just the lake, without the producer
docker compose ps                   # status
docker compose down                 # stop and remove the containers (the volumes are kept)
docker compose down -v              # ... and delete the volumes: all lake data and the producer's position
```

| | URL | |
|---|---|---|
| S3 API | http://localhost:9100 | from other containers: `http://rustfs:9000` |
| Console | http://localhost:9101 | user `sales-pipeline`, password `sales-pipeline-secret` (local only; override with `SALES_PIPELINE_LAKE_ACCESS_KEY` / `SALES_PIPELINE_LAKE_SECRET_KEY`, read by both the compose file and the pipeline) |

From the devcontainer the lake is at `http://host.docker.internal:9100`: the devcontainer is not on the compose network, so it reaches RustFS through the port published on the host.

Spark reads and writes the lake through `s3a://` paths (Hadoop's S3 client), and its tables will be Delta Lake tables (Step 7). The jars it needs (S3 client, Delta Lake) are baked into the devcontainer image, so after pulling changes to `.devcontainer/` rebuild the container. To check the whole setup end to end:

```bash
uv run python -m sales_pipeline.tools.check_lake   # write, list, read back and delete test data on the lake
```

### Replaying the events into the lake

The producer plays the source system: it reads the downloaded files in time order and, every `PRODUCER_FLUSH_INTERVAL_SECONDS`, writes the events that are due as one gzipped JSON Lines object to `s3://landing/events/date=.../hour=.../` (what it delivers is the [data contract](docs/data-contract.md)). Their timestamps are shifted so the replay starts now; `PRODUCER_SPEEDUP` makes it faster than real time.

In the stack it runs as the `producer` service, started by `docker compose up -d` at real time:

```bash
docker compose logs -f producer                    # one line per batch
docker compose stop producer                       # pause; `start` continues where it was
PRODUCER_SPEEDUP=60 docker compose up -d producer  # recreate it at another speed (or set it in a .env file)
docker compose up -d --build producer              # after changing its code
```

It runs from its own small image (`sources/producer/Dockerfile`: Python and boto3, no Spark), reads the downloaded files through a read-only mount, and keeps its position in the `producer-state` volume (`docker compose down -v` deletes it with the lake data, so the replay starts over). If it crashes (e.g. the lake is down) Docker restarts it; once the source is exhausted it exits and stays stopped. Started before the download, it fails with `No *.csv.gz files in /source` and Docker keeps restarting it, more and more slowly, until the files are there.

It also runs outside Docker:

```bash
uv run rees46-producer                          # real time: 3 months of events
PRODUCER_SPEEDUP=60 uv run rees46-producer      # one source hour per minute
```

There it remembers how far it got in `data/producer/state.json`, so stopping it (Ctrl+C) and starting it again continues where it was; delete that file to replay from the beginning. It exits when the source is exhausted. No Spark involved: it is a plain Python process, a package of its own (`sources/producer/`), with its own settings:

| Variable | Default | What |
|---|---|---|
| `PRODUCER_SPEEDUP` | `1` | replay speed: `1` = real time, `60` = one source hour per minute |
| `PRODUCER_FLUSH_INTERVAL_SECONDS` | `60` | how often a batch is written |
| `PRODUCER_SOURCE_DIR` | `data/source/rees46` | the downloaded `.csv.gz` files |
| `PRODUCER_STATE_PATH` | `data/producer/state.json` | its position |
| `PRODUCER_LAKE_ENDPOINT` | `http://host.docker.internal:9100` | S3 API it writes to |
| `PRODUCER_LAKE_ACCESS_KEY` / `PRODUCER_LAKE_SECRET_KEY` | the local RustFS ones | lake credentials |
| `PRODUCER_LOG_LEVEL` | `INFO` | log level |

## The pipeline

The lake has one bucket per layer. So far the pipeline fills bronze and silver, and has started on gold:

```bash
uv run python -m sales_pipeline.jobs.bronze.events             # landing -> bronze events (today and yesterday)
uv run python -m sales_pipeline.jobs.bronze.events --days 7    # catch up on a week (landing keeps 7 days)
uv run python -m sales_pipeline.jobs.bronze.erp                # today's snapshot of the ERP (needs build-erp)
uv run python -m sales_pipeline.jobs.silver.events             # bronze events -> silver events (today and yesterday)
uv run python -m sales_pipeline.jobs.silver.sessions           # silver events -> silver sessions (visits started today and yesterday)
uv run python -m sales_pipeline.jobs.silver.purchases          # silver events -> silver purchases (today and yesterday)
uv run python -m sales_pipeline.jobs.gold.daily_sales          # silver purchases -> gold daily sales (today and yesterday)
uv run python -m sales_pipeline.jobs.gold.monthly_category_growth   # gold daily sales -> monthly growth by category (whole)
uv run python -m sales_pipeline.jobs.gold.top_products         # silver purchases -> top 10 products per department (this month)
uv run python -m sales_pipeline.jobs.gold.top_customers        # silver purchases -> top 100 customers (this month)
```

Each job is named after the table it builds: `jobs/<layer>/<table>.py` writes `s3a://<layer>/<table>`.

In the stack, the `scheduler` service runs them on its own: `bronze.events` every 5 minutes, `silver.events` every hour, `silver.sessions` and `silver.purchases` 10 minutes later (they read what the events job wrote), `gold.daily_sales`, `gold.top_products` and `gold.top_customers` 10 minutes after those, `gold.monthly_category_growth` 10 minutes after it, and `bronze.erp` every day at 03:00 UTC, all also right after `docker compose up -d`. When each job runs is a cron expression (UTC) in its definition, `src/sales_pipeline/orchestration/jobs.py`; after changing one, `docker compose restart scheduler`. Each run shows up in `docker compose logs -f scheduler` (start, exit code, duration, plus the job's own logs); the results appear in the `bronze`, `silver` and `gold` buckets of the console. To see more data arrive, `PRODUCER_SPEEDUP=60 docker compose up -d`. The first start installs the pipeline's dependencies into a volume (a minute or two). `docker compose stop` lets a running job finish first.

**Bronze** (`s3a://bronze/events/`, Parquet, one partition per arrival day) keeps every line that arrived in `landing`, valid or not: the event's fields parsed with the contract's schema, the raw line as received (`_raw`), a `_is_corrupt` flag, and where and when it came from. Running it again rewrites the days it reads, so it never duplicates rows; days that already expired from `landing` stay in bronze. After writing, it checks that the bronze rows of those days are exactly the lines it read (the log says `Reconciled N landing lines read = N rows in ...`), and fails if not.

**Silver** (`s3a://silver/events/`, Parquet, one partition per **event** day, UTC) has the events the business can use: only the valid ones, each once. Valid means it breaks none of the [data contract](docs/data-contract.md)'s rules (a readable line, the required fields present, a known event type, a price >= 0 written as a number with at most 2 decimals, not sent before it happened); the rows that break one go to a quarantine table instead (`s3a://quarantine/events/`, by the day they arrived), whole, with the rules they break (`_failures`), and the job logs how many each rule sent there. The quarantine has a bucket of its own: its rows still carry the `user_id`. After writing, each silver job checks that its key (`event_id`, `session_id` for the sessions) is unique in the days it wrote, and fails if not: then the table is wrong, and the next good run rewrites those days. The silver events job also reconciles its row counts: the bronze rows it read must be the quarantined ones, the valid ones of older event days (left out: their days aren't rebuilt) and the valid ones of its days, which are the events written plus the duplicates left out; it logs both sums (`Reconciled ...`) and fails if they don't add up. A batch delivered twice (same `event_id`s) counts once, and so do the dataset's own identical rows (different `event_id`s, every other field equal). Each product gets its category from the ERP (the latest snapshot in bronze, so run `bronze.erp` first), split into levels (`category_l1`..`category_l4`); brand and category are lowercase, empty means null; and the user is a salted hash (`user_hash`), never the `user_id`. Each run rebuilds the event days it covers (today and yesterday by default, `--days N` for more), so it can run again at any time. After a change to silver's columns, delete `s3a://silver/events` and rebuild it with `--days N` (plain Parquet can't mix schemas; table formats come in Step 7).

**Silver sessions** (`s3a://silver/sessions/`, one partition per day a visit started) has one row per **visit**: a user's events in one `user_session` with no gap over 30 minutes (the dataset's session ids can come back days later, so they are cut into visits), with its start, end, duration, events by type, revenue and whether it bought. `session_id` is a hash of the user, the session and the start. It rebuilds the visits of today and yesterday, reading one more day of events so a visit that crossed midnight is whole.

**Silver purchases** (`s3a://silver/purchases/`, one partition per purchase day) has one row per purchase: the dataset has no baskets, so each is one product bought, an order line. Each carries its visit (`session_id`, the same as in the sessions table) and what led to it there: how many seconds into the visit it came (`seconds_into_session`), and whether that product was viewed or put in the cart before (`viewed_before`, `carted_before`).

The **ERP** is pulled, not pushed: `bronze.erp` reads its four tables straight from the SQLite file (read-only, through JDBC) and keeps one full snapshot per day under `s3a://bronze/erp/<table>/_snapshot_date=.../`, so the lake can tell what a product cost on any past day.

**Gold daily sales** (`s3a://gold/daily_sales/`, one partition per `sale_date`) has the purchases and revenue of each day per category (`category_id`, with its `category_code` and department `category_l1`) and brand; a brand or category the data doesn't know is `unknown`. Only measures that add up are stored, so the same table answers per category, per brand or per month by summing; distinct buyers or an average ticket don't add up across rows, so they are computed from the purchases when needed. It rebuilds today and yesterday, and fails if a day, category and brand is in more than one row.

**Gold monthly category growth** (`s3a://gold/monthly_category_growth/`, one file) has each category's purchases and revenue per month (`month` is its first day), the revenue of the month before (`previous_revenue`) and the change in percent (`revenue_growth_pct`). Both are empty when the category sold nothing in the previous calendar month: December is never compared with October. The latest month is the month so far, so its growth compares part of a month with a whole one. It is built from gold daily sales and rebuilt whole on each run (a small table; a month's growth depends on the month before).

**Gold top products** (`s3a://gold/top_products/`) and **top customers** (`s3a://gold/top_customers/`), one partition per `month`, rank each month by revenue: the top 10 products of each department (`category_l1`; a product's labels are those of its last purchase in the month) and the top 100 customers (`user_hash`, with the number of distinct products they bought); `--top N` changes either. Products or customers with the same revenue share a place (`rank`: 1, 2, 2, 4), so a tie at the last place keeps all of them. A month's ranking can't be added up from its days, so each run rebuilds the whole months its window touches (the current month so far, and the previous one in the first days).

## Configuration

Settings come from environment variables (see `src/sales_pipeline/config.py`); the defaults work out of the box in the devcontainer.

| Variable | Default | Meaning |
|---|---|---|
| `SALES_PIPELINE_DATA_DIR` | `data` | root folder of all datasets |
| `SALES_PIPELINE_DRIVER_MEMORY` | `4g` | Spark driver memory |
| `SALES_PIPELINE_SPARK_MASTER` | unset | Spark master URL (e.g. `local[4]`); unset = `spark-submit --master`, or `local[*]` with plain `python` |
| `SALES_PIPELINE_LOG_LEVEL` | `INFO` | level of the pipeline's own logs (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |
| `SALES_PIPELINE_SPARK_LOG_LEVEL` | `WARN` | level of Spark's JVM logs; only `WARN` or quieter (`ERROR`, `OFF`) has an effect |
| `SALES_PIPELINE_SPARK_JARS` | unset (set by the devcontainer image) | extra jars for Spark, comma-separated, globs allowed (the s3a and Delta Lake jars) |
| `SALES_PIPELINE_LAKE_ENDPOINT` | `http://host.docker.internal:9100` | S3 API of the lake; `http://rustfs:9000` from containers on the compose network |
| `SALES_PIPELINE_LAKE_ACCESS_KEY` | `sales-pipeline` | lake credentials (local RustFS defaults) |
| `SALES_PIPELINE_LAKE_SECRET_KEY` | `sales-pipeline-secret` | never shown when settings are logged or printed |
| `SALES_PIPELINE_USER_HASH_SALT` | `sales-pipeline-user-salt` | secret mixed into the hash of each user in silver; changing it changes every hash (rebuild silver); never shown either |

## Project layout

```
src/sales_pipeline/  the pipeline (the data platform):
  jobs/          the pipeline's entrypoints, jobs/<layer>/<table>.py (bronze/events, bronze/erp, silver/events, silver/sessions, silver/purchases, gold/daily_sales, gold/monthly_category_growth, gold/top_products, gold/top_customers): arguments, Spark session, reads and writes
  tools/         run by hand now and then, not scheduled: check_lake (lake smoke test), profile_source (profile of the source files)
  transforms/    pure functions DataFrame -> DataFrame (the business logic, no I/O)
  quality/       data quality checks: checks.py (the data contract's rules on each bronze event, unique keys of the tables written), reconciliation.py (the rows a job read add up to where they went)
  orchestration/ runs the jobs on a cadence: jobs.py (which, how often), scheduler.py (APScheduler)
  config.py      settings from environment variables
  spark.py       SparkSession factory
  schemas.py     explicit schemas of the datasets
  logging_setup.py
scripts/         helper scripts outside the pipeline (dataset download)
tests/           the pipeline's pytest suite (one shared local SparkSession, chispa for DataFrame comparisons)
sources/         the simulated source systems, separate packages of a uv workspace (never importing the pipeline):
  producer/      rees46-producer: replays the source files into the landing bucket (boto3, no Spark)
  erp/           simulated-erp: builds the ERP database from the source (Spark + SQLite)
docs/            data-contract.md: the events as they arrive in the lake's landing zone, and the ERP's tables
data/            local datasets (not versioned)
```

## Development

```bash
uv run isort . && uv run black .   # format (in this order), before each commit
uv run ruff check .                # lint
uv run pytest                  # all tests, pipeline and sources (need Java 17+: run them in the devcontainer)
uv sync --all-packages         # after changing a pyproject.toml (code changes need no reinstall)
```
