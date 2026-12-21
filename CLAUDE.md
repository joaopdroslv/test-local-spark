# CLAUDE.md

## Project

A learning project: a local PySpark pipeline evolved **step by step** toward production standards (a simulated big data context), over a real e-commerce events dataset (REES46, Oct-Dec 2019, ~177M events; TODO Step 4) replayed into an S3-compatible lake as if it were live, enriched with costs from a small simulated ERP database (SQLite).
The roadmap lives in [`TODO.md`](TODO.md).

## How we work

- **Incremental evolution.** Follow the order in `TODO.md`. Implement **one substep at a time** (`2.1`, `2.2`, ...); by default each substep is one commit.
  Do not bundle several substeps on your own, and do not start the next one until the maintainer asks. The maintainer may decide to do a small step in a single commit (Step 1 was).
- **The maintainer is studying along the way.** After each substep, briefly explain what changed and the concepts behind it (why it is done this way in real projects).
- **Refactors keep behavior.** Structural changes and behavior changes go in separate substeps.
- **Too big? Split first.** If a substep turns out larger than expected, propose splitting it in `TODO.md` before implementing.
- **Commits:** the maintainer commits. At the end of a substep, leave the changes staged and propose a short, one-line Conventional Commits message in English (`feat:`, `fix:`, `refactor:`, `test:`, `docs:`, `chore:`, `build:`, `style:`).
- **Prove it, don't assume it.** Run Spark code before calling a substep done (see "Running Spark from the Windows host"); for refactors, show the output is identical to the previous version.
- **Keep supporting code minimal.** The learning target is the Spark pipeline. Anything around it (data sources, producers, tooling) gets the smallest version that serves the pipeline; refinements that don't help the Spark learning go to "Suggestions" in `TODO.md` instead of being built. Flag scope creep early: if a supporting component grows past the pipeline code, stop and propose cutting it.

## Documentation (keep it current)

In the **same commit** that completes a substep:
- tick its checkbox in `TODO.md`;
- update this file when layout, commands, conventions, schemas or environment change (especially "Current state" and "Commands" below);
- update `README.md` when something user-facing changes (how to set up or run).

## Language

- **Everything in the repo is in English**: code, identifiers, comments, docstrings, log messages, docs, `TODO.md`, commit messages.
- Conversation with the maintainer is in Portuguese (pt-BR).

## Environment

- Devcontainer (`.devcontainer/`): Python 3.13 + OpenJDK 21 (`JAVA_HOME=/usr/lib/jvm/java-21`) + `uv`.
- The venv lives outside the bind mount at `/home/vscode/.venv` (`UV_PROJECT_ENVIRONMENT`), because the Windows bind mount is slow with many files.
- Spark UI forwarded on port `4040`.
- Docker inside the devcontainer (TODO 5.1): feature `docker-outside-of-docker` (`moby: false`, the base image is Debian 13 trixie). The `docker` / `docker compose` CLIs talk to the **host** daemon through the mounted socket, so containers started from the devcontainer are siblings on the host, not nested, and everything under "Docker on this machine" applies to them too. Bind mounts in compose files must use host paths: `${LOCAL_WORKSPACE_FOLDER}` (set in `remoteEnv`), not `/workspaces/...`; prefer named volumes. Use the long syntax (`type: bind`, `source:`): on a Windows host that variable is `d:\...`, whose colon breaks the short `src:dst` syntax under a Linux client; Docker Desktop's daemon accepts that path from a Linux client (verified in 5.6 with a `docker:cli` container standing in for the devcontainer). Verified in the real devcontainer: Docker client/server 29.10.1, Compose v5.8.1, same daemon as the host, full test suite passing. `.devcontainer/devcontainer-lock.json` (written by VS Code on rebuild) pins the exact feature version by digest: commit it, like `uv.lock`.
- Dependencies are managed with `uv` only (`uv add`, `uv add --dev`, `uv sync --frozen --all-packages`); never `pip install`. `uv.lock` is committed.
- **uv workspace**: the root project is the pipeline (`sales-pipeline`, `src/sales_pipeline/`); the simulated source systems are separate member packages under `sources/` (`rees46-producer`, `simulated-erp`), each with its own `pyproject.toml` and dependencies, sharing the one `uv.lock`. `uv sync` alone installs only the root (plus its dev group, which includes the producer for the contract test): use `--all-packages`. Add a dependency to a member with `uv add --package <name> <dep>`. The pipeline never imports a source package (except that dev-only contract test), and the sources never import `sales_pipeline`: their only link is `docs/data-contract.md`.
- **s3a jars are baked into the devcontainer image** (TODO 5.4), in `/opt/spark/extra-jars/`: `hadoop-aws` 3.5.0 (must equal the Hadoop bundled with PySpark 4.2: `hadoop-client-api-3.5.0.jar`), AWS SDK `bundle` 2.35.4 (~650 MB) and `analyticsaccelerator-s3` 1.3.1, the versions hadoop-aws 3.5.0's POM declares. Downloaded at build time with SHA-1 verification; the image sets `SALES_PIPELINE_SPARK_JARS=/opt/spark/extra-jars/*.jar`. When PySpark is upgraded, check its Hadoop version and update the three `ARG`s together. Not `spark.jars.packages`: a job must not need internet (or 650 MB) to start.
- **Delta Lake jars baked in too** (TODO 7.1): `delta-spark_4.2_2.13` 4.5.0 and `delta-storage` 4.5.0, in the same folder, their own image layer, SHA-1 verified. The artifact is built per Spark minor version (`delta-spark_<spark>_<scala>`): the Dockerfile's `DELTA_SPARK` must equal PySpark's major.minor, and `DELTA_VERSION` the Python package's pin (`delta-spark==4.5.0` in `pyproject.toml`, the `DeltaTable` API); upgrade the three together. Only those two jars: the rest of the POM's dependencies (Delta Kernel, the Unity Catalog client) aren't needed for tables by path. `build_spark` configures every session for Delta (`DELTA_OPTIONS`), so a session without the jars (an old image: rebuild it) fails on Delta operations.
- **SQLite JDBC driver baked in too** (TODO 4.4): `sqlite-jdbc` 3.54.1.0 in the same folder, in its own image layer (changing it doesn't download the s3a jars again), so the `*.jar` glob picks it up; `build-erp` finds it with its own glob (`ERP_JDBC_JARS`, default `/opt/spark/extra-jars/sqlite-jdbc-*.jar`). It has no required dependencies. After a change to `.devcontainer/Dockerfile`, rebuild the devcontainer (and `docker build -t sales-pipeline-dev:local .devcontainer` for host-side checks).

### Checking inside the maintainer's running devcontainer

When the maintainer has the devcontainer up (VS Code), run checks in it with `docker exec` instead of starting another environment (launching devcontainers through `npx @devcontainers/cli` was blocked by the permission classifier):

```powershell
docker ps --filter "label=devcontainer.local_folder"            # find it
docker cp script.sh <id>:/tmp/script.sh                         # don't pipe from PowerShell: it adds a BOM and CRLF
docker exec -u vscode -w /workspaces/test-local-pyspark <id> bash -l /tmp/script.sh
```

`remoteEnv` variables (e.g. `LOCAL_WORKSPACE_FOLDER`) exist only in VS Code's terminals, not in `docker exec` sessions.

### Running Spark from the Windows host (for checks)

The host has only Java 8, so PySpark 4.x can't run there. To check Spark code without opening the devcontainer, build its image once and run against a read-only mount of the repo, with the venv inside the container:

```powershell
docker build -t sales-pipeline-dev:local .devcontainer
docker run --rm -v "D:\test-local-pyspark:/workspace:ro" -w /workspace `
  -e UV_PROJECT_ENVIRONMENT=/tmp/venv -e UV_LINK_MODE=copy `
  sales-pipeline-dev:local bash -c "uv sync --frozen --all-packages -q && uv run --frozen python <script>"
```

Windows PowerShell 5.1 strips embedded double quotes from native command arguments: for anything non-trivial, put the shell commands in a script file and mount it.

Proving a refactor kept behavior (used in 2.7 / 2.8): generate a few million rows, run the old version (`git show HEAD:<file>`) and the new one, and compare results with `exceptAll` both ways plus ordered `collect()` equality. To capture what a script `show()`s, patch `pyspark.sql.classic.dataframe.DataFrame.show` (in PySpark 4 the concrete DataFrame is that subclass, not `pyspark.sql.DataFrame`) and `SparkSession.stop`.

### Docker on this machine (shared with other stacks)

Other compose projects run on the same Docker daemon; breaking them is not acceptable.
- **Always pin the compose network to a fixed subnet.** Never use `172.14.0.0/16`, `172.18.0.0/16` (the `bevi-data-pipelines` work stack depends on them), `172.31.250.0/24`, or `172.30.213.0/24` (taken by `D:\bigdata-context-experiments`). **This project uses `172.30.215.0/24`** (compose project `sales-pipeline`). Check before `up`: `docker network ls` + `docker network inspect <net> --format '{{range .IPAM.Config}}{{.Subnet}}{{end}}'`.
- **Host ports already taken:** `8080` (another Airflow), `8090` (lakehouse-lab Airflow), `9000`/`9001` (lakehouse-lab RustFS), `27019`, `27117`, `27118`, `3316`–`3318` (bevi stacks). **This project uses `9100` (S3 API) and `9101` (RustFS console).** Pick other host ports for anything new, and check both listening sockets (`Get-NetTCPConnection -State Listen`) and the port bindings of stopped containers (`docker inspect`).
- Never touch containers, networks or volumes of other compose projects.
- Git Bash rewrites container paths (`/opt/...`) in `docker compose exec` args: prefix with `MSYS_NO_PATHCONV=1`.

## Commands

Run from the repo root (data paths are relative to it).

```bash
uv sync --frozen --all-packages                    # install pinned deps (pipeline + sources/*)

uv run isort . && uv run black .                   # format, in this order, before each commit
uv run ruff check .                                # lint
uv run pytest                                      # tests (need Java 17+: devcontainer, or the container below)

uv run python -m sales_pipeline.jobs.bronze.events [--days N] [--input URI] [--output URI]
                                                   # landing events -> s3a://bronze/events (Parquet, by
                                                   # _landing_date); re-reads the last N arrival days (2),
                                                   # rewriting only their partitions: idempotent
uv run python -m sales_pipeline.jobs.bronze.erp [--input DB] [--output URI]
                                                   # today's snapshot of the ERP's 4 tables (JDBC, read-only)
                                                   # -> s3a://bronze/erp/<table>/_snapshot_date=...; idempotent
uv run python -m sales_pipeline.jobs.silver.events [--days N] [--input URI] [--output URI]
        [--quarantine URI]                         # bronze -> s3a://silver/events (valid events, each once;
                                                   # Parquet by event_date, UTC); rebuilds the last N event
                                                   # days (2): idempotent; the rows failing the checks ->
                                                   # s3a://quarantine/events (by _landing_date)
uv run python -m sales_pipeline.jobs.silver.sessions [--days N] [--input URI] [--output URI]
                                                   # silver events -> s3a://silver/sessions (one row per
                                                   # visit; Parquet by session_date, the start day); rebuilds
                                                   # the visits of the last N days (2), reading one day more
uv run python -m sales_pipeline.jobs.silver.purchases [--days N] [--input URI] [--output URI]
                                                   # silver events -> s3a://silver/purchases (one row per
                                                   # purchase, with its visit; by event_date); last N days (2)
uv run python -m sales_pipeline.jobs.gold.daily_sales [--days N] [--input URI] [--output URI]
                                                   # silver purchases -> s3a://gold/daily_sales (purchases and
                                                   # revenue per day x category x brand; by sale_date); last N days (2)
uv run python -m sales_pipeline.jobs.gold.monthly_category_growth [--input URI] [--output URI]
                                                   # gold daily sales -> s3a://gold/monthly_category_growth (revenue
                                                   # per month x category, growth over the previous calendar
                                                   # month; one file, rebuilt whole)
uv run python -m sales_pipeline.jobs.gold.top_products [--days N] [--top N] [--input URI] [--output URI]
uv run python -m sales_pipeline.jobs.gold.top_customers [--days N] [--top N] [--input URI] [--output URI]
                                                   # silver purchases -> s3a://gold/top_products (top 10 per
                                                   # department) / top_customers (top 100), by month: rebuild
                                                   # the whole months the last N days (2) touch
uv run python -m sales_pipeline.tools.check_lake   # smoke test: Spark writes/lists/reads/deletes on the lake
uv run python scripts/download_rees46.py [FILE ...] [--dest DIR]
                                                   # REES46 Oct-Dec 2019 (.csv.gz, ~7.6 GB) -> data/source/rees46/
                                                   # skips files already there; size + SHA-256 checked
uv run python -m sales_pipeline.tools.profile_source [--input DIR] [--top N]
                                                   # profile of the source files to stdout (one-off, ~1.5 h,
                                                   # memory hungry: see "Spark guidelines")

# The simulated source systems (sources/*, console scripts of their packages)
uv run build-erp [--input DIR] [--output FILE]     # simulated ERP from the source -> data/source/erp/erp.db
                                                   # (SQLite; deterministic; one pass over the .csv.gz)
uv run rees46-producer                             # replay the source into s3://landing/events/ (no Spark;
                                                   # PRODUCER_* env vars: SPEEDUP, FLUSH_INTERVAL_SECONDS, ...;
                                                   # resumes from data/producer/state.json; delete it to restart)

docker compose up -d                               # RustFS (S3 API :9100, console :9101) + buckets + producer
                                                   # + scheduler (bronze every 5 min, silver events hourly,
                                                   # sessions + purchases 10 min later, gold daily sales and
                                                   # rankings at :20, monthly growth at :30, ERP daily 03:00 UTC)
docker compose up -d storage-init                  # the lake only (RustFS + buckets), no producer
docker compose up -d --build producer              # rebuild the producer's image after changing sources/producer
PRODUCER_SPEEDUP=60 docker compose up -d producer  # (re)create it at another speed (also: .env file)
docker compose stop producer                       # pause the replay (position kept in volume producer-state)
docker compose logs -f producer                    # one line per batch
docker compose logs -f scheduler                   # job runs (start, exit code, duration) + their logs
docker compose restart scheduler                   # after changing a job's cron in orchestration/jobs.py
uv run python -m sales_pipeline.orchestration.scheduler   # the same scheduler outside Docker
docker compose down                                # stop (volumes kept; add -v to wipe the lake AND the position)
```

From the Windows host, run the tests in the devcontainer image (read-only mount, so no pytest cache):
`uv sync --frozen --all-packages -q && uv run --frozen pytest -p no:cacheprovider -v` inside the `docker run` shown in "Running Spark from the Windows host".

Tooling notes:
- Packaging: `uv_build` backend, src layout: `src/sales_pipeline/` is what goes into the wheel (and `sources/<member>/src/<module>/` for each source package). `uv sync` installs them in **editable** mode, so code changes need no reinstall; only changes to `pyproject.toml` need a new `uv sync`.
- Formatters: **isort, then black** (`uv run isort . && uv run black .`), before each commit; ruff only lints (`uv run ruff check .`). All three configured in `pyproject.toml`, line length 100: isort with `profile = "black"` (it wraps imports as black would, so neither undoes the other), ruff with rules `E, F, UP, B` (no `I`: import order is isort's). Never `ruff format`: it differs from black in details, and two formatters would keep rewriting each other's output. Run format + lint before proposing a commit.
- `.gitattributes` forces LF everywhere (the host has `core.autocrlf=true`; the code runs in Linux).
- Windows PowerShell 5.1 reads UTF-8 files without BOM as ANSI: don't rewrite repo files with `Get-Content` / `Set-Content` (it corrupts characters like `→`). Use the file edit tools or Python with `encoding="utf-8"`.
- No pre-commit hooks and no CI on purpose (overkill for now); they are listed under "Suggestions" at the end of `TODO.md`.

## Spark guidelines

- Use the DataFrame API with `from pyspark.sql import functions as F`; avoid Python UDFs unless there is no built-in alternative.
- Never `collect()` / `toPandas()` a large DataFrame; inspect with `show()`, `limit()`, `explain()`.
- Read raw data with an explicit schema, never with `inferSchema`.
- Verified gotchas of the JSON reader (PySpark 4.2), relevant for bronze / data quality:
  - it silently **coerces** invalid values into a `decimal` column, even in `FAILFAST`: `"12,50"` → `1250.00`, `12.505` → `12.51`. Only uncoercible values (`"abc"`) become null / raise. Validate money on the raw text.
  - it only parses the fields a query uses (column pruning): selecting some columns never notices a bad value in the others. To validate a whole record, read all of it.
- Verified while profiling the REES46 source (4.2):
  - **gzip can't be split**: each `.csv.gz` is read by one task on one core, whatever the cluster size (Oct: 1 partition, 134 s for one parsing pass). Read it once, `repartition()` and `persist()`, or convert it to Parquet, before running many queries.
  - Spark 4 runs in **ANSI mode** by default: an invalid `cast` / `to_timestamp` raises instead of returning null. To survive bad values use `try_cast` / `try_to_timestamp` (they return null).
  - CSV with `header` + an explicit schema ignores the header line unless `enforceSchema=False`, which checks its column names. `pathGlobFilter` keeps leftovers (`*.part`) out of a folder read. `_metadata.file_name` gives each row's source file (replaces `input_file_name()`).
  - `approx_count_distinct` (HyperLogLog) on 7.8M distinct seconds was off by +0.8%: fine for profiling, not for reconciliation.
  - Memory: the whole profile (177M rows, `local[*]` with 16 cores, 4 GB driver heap) ran in 91 min with two task retries after `OutOfMemoryError` (exact-duplicate `groupBy` over all columns). Under Docker Desktop the WSL2 VM fills with page cache when reading tens of GB and can starve the Windows host: a first run without limits was killed for that; capping the container (`docker run --memory=8g`) fixed it.
- JDBC with SQLite (verified in 4.4, sqlite-jdbc 3.54.1.0):
  - Spark 4's JDBC writer can't create SQLite tables: it checks whether the table exists by querying it and only accepts the failure as "not found" when the driver reports a standard SQLSTATE, which sqlite-jdbc doesn't, so it re-raises `no such table`. Create the schema with SQL first (`simulated_erp.database.create_database`), then write with `mode("append")`.
  - Types: a column declared `INTEGER` is read as a 32-bit `int` (declare `BIGINT` for ids that may not fit); `BIGINT` is read as `decimal(20,0)` (the driver reports it unsigned): set the JDBC option `customSchema` (`"product_id BIGINT, ..."`) to read it as `bigint`; `NUMERIC(10,2)` is stored as a float but read as `decimal(10,2)` (exact for 2-decimal values); write timestamps as text.
  - `coalesce(1)` before writing: SQLite takes a single writer. 250K rows wrote in ~6 s, on the Windows bind mount too.
  - Foreign keys are only enforced on connections that enable them (Spark's don't): check with `PRAGMA foreign_key_check` after loading.
  - Read-only connection: property `open_mode` = `"1"` (SQLITE_OPEN_READONLY); a write then fails with `SQLITE_READONLY` (verified in 6.1b).
  - Partitioned read (`column`, `lowerBound`, `upperBound`, `numPartitions`): Spark splits the value **range** into equal slices, one query each; the bounds filter nothing, and rows are balanced only if values are evenly spread (ERP products: 130K / 64K / 4K / 41K rows). Get the bounds with a `(SELECT count(*), min(..), max(..) FROM t) AS b` subquery; on an empty table min / max are NULL, and a query whose first column is an untyped NULL fails inside sqlite-jdbc ("column -1 out of bounds").
  - The JDBC reader adds metadata to each field (e.g. its scale): compare schemas with chispa's `ignore_metadata=True`.
- Lake access (`s3a://`, verified on RustFS in 5.4): all `fs.s3a.*` options are set by `build_spark()` from `Settings` (`s3a_options()`); paths come from `Settings.lake_uri(bucket, ...)`; list / delete files with `sales_pipeline.lake` (Hadoop FileSystem through py4j). Gotchas:
  - `spark.jars` globs are only half supported (classpath yes, `addJar` no: "Jar ... not found"), so `build_spark()` expands them itself (`expand_jars()`).
  - S3 has no folders: deleting the last object under a prefix makes S3A leave an empty directory marker (`prefix/`) for the parent. Temporary data goes directly under the bucket root.
  - With the default committer, every output file is "renamed" (copy + delete) at commit: write time grows with the file count (1 file 5.4s, 16 files 20.0s). Mind the number of output files; the magic committer is TODO 9.7.
  - `python -m sales_pipeline.tools.check_lake` is the end-to-end smoke test of the whole lake setup.
- Verified while building bronze (6.1):
  - Reading a `key=value` folder tree (`landing/events/date=.../hour=...`) adds the keys as typed columns (`date` date, `hour` int) with any file source, text included; a filter on them prunes folders before any file is opened.
  - `from_json` with `PERMISSIVE` never drops a line: broken JSON gives all-null fields, a value of the wrong type nulls only that field, an empty line gives a null struct. Add a `_corrupt_record` string field to the schema to know which lines failed (Spark's default `columnNameOfCorruptRecord`). It coerces `"12,50"` into `1250.00` like the JSON reader, unflagged.
  - `mode("overwrite")` on a partitioned table deletes the **whole** table unless `partitionOverwriteMode` is `dynamic` (then only the partitions written are replaced). Works on S3A with the default committer.
  - A missing input path fails when the DataFrame is created (not lazily): `AnalysisException` with `getCondition() == "PATH_NOT_FOUND"`, also for an S3 prefix with no objects.
- Verified while building silver (6.2a):
  - Dedup with `row_number()` over `Window.partitionBy(key).orderBy(...)`, keeping row 1: which copy survives is decided by the order, while `dropDuplicates` keeps whatever row it meets first. Nulls in the key group together (two rows with null `brand` are duplicates), like in `groupBy`.
  - The day of a timestamp (`to_date`, partitions by day) depends on the session time zone, which defaults to the JVM's, i.e. the machine's: `build_spark` pins `spark.sql.session.timeZone` to UTC. A tz-aware Python `datetime` in `F.lit` is an exact instant whatever the session zone.
  - Rebuilding partitions by **event** day from data read by **arrival** day: read every arrival day from the window's first day on (an event is never sent before it happens) and write only the event days of the window, or an older day's late events replace that day with a part of it.
- Verified while enriching silver (6.2b):
  - In ANSI mode (Spark 4's default) `element_at` / `[]` past the end of an array raise; `try_element_at` returns null (category levels of a 2-level code).
  - Without table statistics Spark's size estimates multiply through joins: the ERP's products (240K rows) joined with its categories was estimated at 4.3 GB, so a join of the events with it was planned as a sort-merge join (both sides shuffled). `F.broadcast()` on the side known to be small gives a broadcast hash join.
  - Plain Parquet doesn't evolve schemas: after changing a table's columns, delete it and rebuild it (or files with the old and new schema get mixed). Table formats handle it (Step 7).
  - A Python value in `F.lit` (e.g. a salt) is part of the query plan: it shows in `explain()` and in the Spark UI's SQL tab.
- Verified while building purchases (6.3b):
  - "Did this happen before, in this group?": `max(condition)` over a window framed `rowsBetween(unboundedPreceding, -1)` (every row before the current one); on the first row the frame is empty and `max` is null, so `coalesce(..., False)`. Checked against the same question answered with a join (0 differences on 19,255 purchases).
  - Writing an empty DataFrame (no purchases yet) leaves a table with no data files, only `_SUCCESS`; plain Parquet keeps its schema inside the data files, so reading that table back fails with `UNABLE_TO_INFER_SCHEMA`. Read it with `spark.read.schema(...)` (found on the stack at startup: the job exited 1). Table formats keep the schema in their metadata (Step 7). A job reading such a table without knowing its schema (gold reading silver purchases) treats `UNABLE_TO_INFER_SCHEMA` like `PATH_NOT_FOUND`: nothing yet. Every job does both since 6.6d (before, a new bronze, silver events or sessions table whose first run wrote no rows failed every run until a row came).
- Verified while building sessions (6.3a):
  - Sessionizing with window functions: `lag(event_time)` over each session's events in time order flags the events that start a visit (the first, or more than 30 minutes after the previous one), and a running `sum` of the flags (`rowsBetween(unboundedPreceding, currentRow)`) numbers the visits; then a plain `groupBy`. A timestamp minus `F.expr("INTERVAL 30 MINUTES")` compares exactly (milliseconds included); `F.timestamp_diff("SECOND", a, b)` gives whole seconds.
  - The visit number depends on how much of the session a run reads: a key that must stay the same across runs comes from the visit itself (user, session, first event's time), hashed into one `session_id`.
  - `sum(when(..., price).otherwise(0))` widens a `decimal(10,2)` sum to `decimal(22,2)` (the `0` is an int, `decimal(10,0)`); `coalesce(sum(when(..., price)), 0)` keeps the sum's own `decimal(20,2)`.
  - Window functions over a whole month are expensive: sessionizing October (42M events, 9.2M sessions) took 48 min in `local[*]` (16 cores, 8 GB), the sort of every session's events plus a shuffle per window. A run over a few days takes a few minutes.
- Verified while checking quality (6.4):
  - A list of reasons per row: `F.array_compact(F.array(*[F.when(broken, name) ...]))`; `when` without `otherwise` is null when its condition is false **or null**, so a rule over a null value never fires, and `array_compact` drops the nulls.
  - A filter drops the rows where its condition is null, not only false: `event_time >= day` silently dropped the rows without an `event_time` before the checks could count them (found on the stack: 1 of 2 corrupt lines counted). Say what a null should do (`recent | F.col("event_time").isNull()`).
  - A table rebuilt by arrival day (the quarantine) must be built from every row of the arrival days it rewrites: filtered also by event time, a failed row that arrived after midnight with yesterday's time was written by one run and dropped by the next.
  - Dynamic partition overwrite replaces only the partitions the write has rows for: a day whose rows all pass now (after a rule is relaxed) keeps its old quarantined rows until deleted by hand.
  - A check after a plain Parquet write sees the table as written, but can't undo it: the bad rows are already there when the job fails (the next good run rewrites those days). Table formats let a job write, check, then publish (write-audit-publish, Step 7).
  - Building a `Column` (`F.col`, `F.lit`) needs a running Spark session (`AssertionError` on `SparkContext._active_spark_context` without one): a module can't hold Columns as constants, so rules are returned by a function.
  - A JSON value's text, for rules the parse would hide: `F.regexp_extract("_raw", r'"price"\s*:\s*([^,}\s]+)', 1)` gives the price token as written (`"12,50"` gives `"12`, still not a number). Over the producer's real output (3M events, all 104,339 distinct prices of the source) every price is well-formed: Python's float repr never adds decimals.
- Verified while building gold (6.6):
  - In ANSI mode a division by zero raises (`1.00 / 0.00`: `ArithmeticException`, `DIVIDE_BY_ZERO`); `F.try_divide` gives null (a growth over a month whose revenue was 0).
  - `lag` over a window gives the previous **row**, not the previous month: with a month missing, the row before is older. Check it is the one wanted (`lag(month) == add_months(month, -1)`). The retired synthetic analysis didn't (on Oct-Dec 2019: 2 December rows compared with October).
  - Top N per group: `rank()` over a window by group ordered by the measure, then `rank <= N`. `row_number` cuts ties by an arbitrary order (always N rows); `rank` keeps every row tied at the cut (on the stack: 11 rows in a top 10, three products tied 9th); `dense_rank` lets ties above the cut push extra places in.
  - A row's values as of its latest event, in a `groupBy`: `F.max(F.struct("event_time", "event_id", ...))` (structs compare field by field), then `_last.<field>`; checked against a `row_number` over each group (0 differences on Oct-Dec 2019).
  - Overwriting a path the same query reads doesn't fail up front: `mode("overwrite")` on a Parquet path deletes the table first, then the read fails (`FAILED_READ_FILE.FILE_NOT_EXIST`) and the table is **gone** (checked on a local table). A table rebuilt whole is written to another path than its inputs (gold monthly growth reads gold daily sales).
- Verified while reconciling row counts (6.9):
  - `df.observe(Observation(name), *aggregates)` counts the rows passing that point of the plan **while the query runs** (a write included: partitioned, dynamic overwrite, a `repartition` after it), with no second read; `observation.get` waits for the query, then gives a dict (`{"rows": 1000}`). Before the query has run, `get` blocks: read it only after the action. An empty input gives 0s. Several aggregates in one observation (`count("*")`, `count_if(condition)`), several observations in one query, and a name reused by later queries of the session all work.
  - It counts the rows that really passed: an action that stops early (`limit(5).collect()`) gives 5 of 1000. And an observed DataFrame counts for **one** query: used in a second action, `get` keeps the first action's numbers (a full write after a `limit(5)` still says 5); used on two branches of one query (a union of two filters of it), its rows were counted once (1000, not 2000). Observe a DataFrame that feeds exactly one write, and keep an unobserved one for anything else (the silver events job observes `events` for the write and passes the plain one to `log_summary`).
  - **Adaptive execution loses the counts of an empty result** (found on the stack: the silver events job failed on its first runs). When a shuffle stage's output is empty, AQE's rule `AQEPropagateEmptyRelation` replaces the rest of the plan by an empty relation, the observation node with it, and `get` fails inside PySpark (`PythonSQLUtils.toPyRow`: `java.lang.AssertionError: assertion failed`). It took an observed DataFrame, a filter leaving no rows, then a `repartition` (as `lake.overwrite_partitions` does): 1000 rows observed, 0 written. Without AQE, without the shuffle, or with that rule excluded, `get` gave 1000. An empty write is common here (the quarantine, usually; landing without lines in the window), so `build_spark` excludes the rule (`spark.sql.adaptive.optimizer.excludedRules`); queries that turn out empty still run, over no rows, with the same result.
  - Why not `count()` after the write: it is another pass over the input (for bronze, every gzipped landing file again), and an input that changes meanwhile gives another number (landing gets a batch every few seconds), so a correct run would fail to reconcile. The writes' outputs are counted by reading them back (Parquet: cheap): that is what is stored.
- Verified while choosing the table format (7.1, Delta Lake 4.5.0 on Spark 4.2.0):
  - Delta publishes one artifact per Spark minor version (`io.delta:delta-spark_4.2_2.13`); Maven's search index lagged behind (it listed only `delta-spark_2.13` up to 4.0.0): list `https://repo1.maven.org/maven2/io/delta/` itself. Iceberg had no runtime for Spark 4.2 (`iceberg-spark-runtime-4.0` / `4.1` only, up to 1.12.0).
  - Ivy (`spark.jars.packages`) resolved 30 jars for Delta, most of them older copies of jars PySpark already ships (Hadoop 3.4.2, Parquet 1.16, Jackson 2.15). With only `delta-spark` + `delta-storage` added, every operation Step 7 needs worked, locally and on RustFS through s3a: write / read, dynamic partition overwrite, `MERGE` through `DeltaTable`, `mergeSchema`, time travel (`versionAsOf`), history, `OPTIMIZE` (39 files into 3), `VACUUM`, and an empty table that keeps its schema in the log.
  - A session needs both `spark.sql.extensions` and `spark.sql.catalog.spark_catalog` (`DELTA_OPTIONS`): without the catalog even writing a table by path failed (a planted bug in 7.1).
  - Delta's own jobs on a tiny table: reading the log's state ran 50 tasks, `VACUUM` 10,000 (to look at in 7.5).
- Transformations are pure functions (`DataFrame -> DataFrame`) in `transforms/`, with all I/O kept in the jobs.
- Jobs get their session from `sales_pipeline.spark.build_spark(app_name)`; never build a `SparkSession` or call `.master()` in job code. The master comes from `SALES_PIPELINE_SPARK_MASTER`, `spark-submit --master`, or Spark's `local[*]` default.

## Code conventions

- **Keyword arguments in calls to our own functions**: a call that passes two or more arguments names every one of them (`lake.read_back(spark=spark, uri=target, schema=silver.schema, ...)`), so a call reads without opening the function and swapped arguments can't go unnoticed. A call with a single argument may stay positional (`first_day(args.days)`). Calls into libraries (PySpark, the standard library, boto3) are left as their docs write them. The `*args` of a function stay positional (Python can't name them), e.g. the rows of a test builder (`make_bronze({...}, {...})`).

- **A blank line opens every function and class body**: after the `def` / `class` line (after the closing `):` when the signature spans several lines), or, when there is a docstring, the docstring stays glued to the header and the blank line comes after it. A class or function whose only statement is its docstring needs none. Black keeps these lines (checked with black 26.12) but doesn't add them: write them by hand.

  ```python
  def overwrite(df: DataFrame, uri: str) -> None:
      """Write `df` as Parquet in one file, replacing the whole table at `uri`."""

      df.coalesce(1).write.mode("overwrite").parquet(uri)


  class Settings:

      data_dir: str
  ```

## Job conventions

Every job in `src/sales_pipeline/jobs/` follows the same shape (see `jobs/silver/sessions.py`), and so does every tool in `tools/` (`tools/check_lake.py`):
- named after the table it builds: `jobs/<layer>/<table>.py` writes `s3a://<layer>/<table>` (where it reads from goes in its docstring, not its name); its scheduler name is `<layer>.<table>`. One exception: `silver.events` also writes the quarantine (`s3a://quarantine/events`), its second output, because one check splits the rows between the two;
- module docstring with the run command; run as `uv run python -m sales_pipeline.jobs.<layer>.<table>`;
- `parse_args(argv=None)` with `argparse`, and `main(argv=None)`, so tests can call `main([...])`;
- `main()` order: `parse_args` → `configure_logging()` → `load_settings()` → its inputs (paths, `window.first_day(args.days)`) → `with build_spark(app_name="<job-name>", settings=settings) as spark:` (a `SparkSession` is a context manager: stopped however the block ends, `return` included) → the steps;
- `main()` orchestrates named steps, so it reads top to bottom as what the job does: read (a job function returning None when there is nothing yet, over `lake.read_table`), transform (`transforms/`), write (`lake.overwrite_partitions` / `lake.overwrite`), read back (`lake.read_back`, with the schema written), `log_summary(written)`, `check_unique(table=written, key=KEY, name=target)`. The mechanics that is the same in every job lives once in a shared helper (`lake`, `jobs/window.py`, `quality.checks`); what is the job's own stays in the job: `KEY` at the top of the module (the table's grain) and `log_summary` (its measures and message, one log line per partition: `logger.info(message, *row)`). No base class: the jobs differ in shape (4 ERP tables, two outputs in silver events, a table rebuilt whole, whole months);
- paths: a CLI argument (`--input` / `--output`) overrides the default derived from `Settings`;
- where the job runs (master, cores, memory) is never a job argument: it comes from config / spark-submit;
- business logic goes to `transforms/`; the job only reads, calls transforms, and writes or shows;
- **jobs vs tools**: a job is part of the pipeline (scheduled, or read by other jobs); a tool is run by hand now and then (smoke tests, profiling) and lives in `tools/`. A tool's own code (its transforms, readers, schemas) lives with it, never in the pipeline's `transforms/`, `sources.py` or `schemas.py`; a tool with more than one module is a package run through its `__main__.py` (`tools/profile_source/`);
- results the job is meant to produce go to stdout (or storage); progress and timings go to the log;
- never block on user input by default: jobs run unattended (containers, schedulers). An opt-in pause (e.g. to keep the Spark UI up) must tolerate a missing stdin.

## Test conventions

- `pytest` + `chispa` (`assert_df_equality` shows which row/column differs). Config in `pyproject.toml` (`--import-mode=importlib`: tests import the installed package).
- One `spark` fixture for the whole run (`tests/conftest.py`, scope `session`): built with `build_spark()` and **explicit** `Settings` (never the caller's env), `local[1]`, 1 shuffle partition, time zone UTC, and only the SQLite JDBC and Delta jars when the image has them (no s3a jars: unit tests never touch the lake). Tests must not change global session state.
- Test transforms with tiny hand-built DataFrames that state the case being tested; declare the expected schema as a DDL string (`"id int, value string"`) so types are exact.
- Input builders: a fixture builds the input DataFrame from partial dicts over a plausible default row, so each test only writes the fields its case is about (e.g. `make_raw(*overrides)` over `DEFAULT_EVENT` in `tests/tools/profile_source/test_profile.py`).
- Compare whole results with `assert_df_equality(..., ignore_nullable=True)`: schema, values **and row order** (the sort is part of each function's contract).
- A job's I/O worth testing (which files it reads, how it writes) goes in small functions of the job module, tested on local folders under `tmp_path` (`tests/jobs/`); `main()` itself isn't called from tests (it stops the shared session).
- Tests mirror the package layout: `tests/jobs/silver/test_sessions.py` tests `sales_pipeline/jobs/silver/sessions.py`, `tests/tools/profile_source/test_profile.py` tests `sales_pipeline/tools/profile_source/profile.py`. Each source package keeps its tests next to it (`sources/<member>/tests/`, the ERP's with its own `spark` fixture); `pytest` at the root runs them all (`testpaths`).
- Check that new tests can fail: plant a bug in a throwaway copy (e.g. drop a filter, flip a sort) and confirm a test catches it (done in 3.2: 8 of 8 planted bugs caught; 4.2: 10 of 10; 4.3: 7 of 7; 4.4: 11 of 11; 5.5: 18 of 18; 6.1: 11 of 11, plus one equivalent mutant; 6.1b: 10 of 10; 6.1c: 9 of 9; 6.2a: 20 of 21, plus one equivalent mutant; 6.2b: 18 of 18; 6.3a: 23 of 23; 6.3b: 18 of 18; 6.4a: 23 of 23; 6.4b: 10 of 10; 6.5: 8 of 8; 6.6a: 11 of 11; 6.6b: 14 of 14; 6.6c: 16 of 16; 6.6d: 3 of 3, the read-backs in `main()` checked by running the jobs on new tables instead, since tests don't call `main()`; 6.6e: 10 of 10; 6.9: 17 of 17, one after adding the case it survived, a valid event at the window's first instant, plus two tests reproducing a failure found on the stack before fixing it).
- Tests need Java 17+: they run in the devcontainer, not on the Windows host.

## Logging conventions

- No `print` in pipeline code: each module does `logger = logging.getLogger(__name__)` and logs with lazy %-formatting (`logger.info("Read %s rows", n)`). Each job's `main()` calls `configure_logging()` once, first thing.
- Exception: job and tool modules (`jobs/<layer>/*.py`, `tools/`) name their logger explicitly (`logging.getLogger("sales_pipeline.jobs.<layer>.<table>")`, `"sales_pipeline.tools.<tool>"`), because they run as the entrypoint (`python -m`, spark-submit) where `__name__` is `"__main__"`.
- Data shown to the user on purpose (e.g. `DataFrame.show()` in an analysis job) is output, not logging; it stays on stdout. Logs go to stderr.
- Two log streams: ours (Python `logging`, `SALES_PIPELINE_LOG_LEVEL`) and Spark's (log4j in the JVM, set by `build_spark()` from `SALES_PIPELINE_SPARK_LOG_LEVEL`).
- Verified gotcha (PySpark 4.2): when the JVM is started from Python, Spark pins its console at WARN. `setLogLevel` / `spark.log.level` can make it quieter (`ERROR`, `OFF`) but never louder: `INFO` shows nothing more. Use the Spark UI to follow jobs.

## Configuration conventions

- All runtime settings of the pipeline live in `src/sales_pipeline/config.py` (the source packages have their own: `PRODUCER_*` in `rees46_producer/config.py`, `ERP_JDBC_JARS`): env vars prefixed `SALES_PIPELINE_`, each with a default that works in the devcontainer. Add new settings there (and to the README table), never as constants scattered in jobs.
- Jobs call `load_settings()` at startup; nothing reads `os.environ` at import time.
- Dataset locations are strings derived from `data_dir` (properties on `Settings`), so they can become `s3a://` URIs (`Settings.lake_uri`) without code changes.
- Secrets (`lake_secret_key`, `user_hash_salt`) are `field(repr=False)`: logging or printing `Settings` must never leak them. Any new secret setting follows the same rule (and gets a test in `tests/test_config.py`).
- Lake endpoint per place: devcontainer / host scripts → `http://host.docker.internal:9100` (default; the devcontainer is not on the compose network, so it goes through the published port); containers on the compose network → `http://rustfs:9000` (the producer: `PRODUCER_LAKE_ENDPOINT`, set in the compose; a Spark cluster later: `SALES_PIPELINE_LAKE_ENDPOINT`). `host.docker.internal` is provided by Docker Desktop; on a plain Linux Docker a container needs `--add-host=host.docker.internal:host-gateway`.
- The compose file reads the same `SALES_PIPELINE_LAKE_ACCESS_KEY` / `SALES_PIPELINE_LAKE_SECRET_KEY` as the pipeline (one setting, one name) for RustFS and `storage-init`, and passes them to the producer as `PRODUCER_LAKE_ACCESS_KEY` / `_SECRET_KEY`. It passes `SALES_PIPELINE_USER_HASH_SALT` to the scheduler the same way. Compose-only variables: `PRODUCER_SPEEDUP`, `PRODUCER_FLUSH_INTERVAL_SECONDS`, `PRODUCER_LOG_LEVEL` (passed through) and `LANDING_RETENTION_DAYS` (default 7).

## Current state

_Update this section as steps are completed._

**Completed steps:** Step 1 (repo hygiene: formatters and linter, README), Step 2 (project structure: package, config, Spark factory, logging, jobs, pure transforms), Step 3 (tests), Step 4 (the source), Step 5 (lake + replay producer; 5.7, injected data issues, deferred). The synthetic flat sales dataset those steps were built on (generator, 5 analyses, `SALES_SCHEMA`) is retired (6.10, done early); it remains in the git history. Step 5 in short: Docker in the devcontainer; RustFS + buckets via compose; lake endpoint and credentials in config; Spark ↔ RustFS via s3a, verified by `check_lake`; the replay producer, `sources/producer/`, running as the compose service `producer`; landing objects expire after 7 days; README has a quick start.

Step 4 in short: REES46 downloaded (`scripts/download_rees46.py`), profiled (`tools/profile_source/`, findings under 4.2 in `TODO.md`), its landing events described in `docs/data-contract.md` (`LANDING_EVENT_SCHEMA`), and the simulated ERP built from it (`build-erp`, `sources/erp/` -> `data/source/erp/erp.db`, second part of the contract). The two simulated source systems (producer, ERP) live outside the pipeline package, in a uv workspace (`sources/*`).

Step 6 so far: bronze (6.1, `jobs/bronze/events.py`: landing -> `s3a://bronze/events`, Parquet by arrival day, raw lines kept), the ERP's daily snapshots in bronze (6.1b, `jobs/bronze/erp.py` -> `s3a://bronze/erp/<table>/_snapshot_date=...`) and silver events (6.2, `jobs/silver/events.py` -> `s3a://silver/events`, Parquet by event day: usable events, deduplicated, with the ERP's product category, category levels and a salted hash instead of the `user_id`), silver sessions (6.3a, `jobs/silver/sessions.py` -> `s3a://silver/sessions`: one row per visit, each user's events of a `user_session` cut after 30 minutes without an event) and silver purchases (6.3b, `jobs/silver/purchases.py` -> `s3a://silver/purchases`: one row per purchase, with its visit and whether the product was viewed / carted before), all run on a cadence by the compose service `scheduler` (6.1c, APScheduler; an early 10.5). Only rows that pass the data contract's rules enter silver (6.4a, `quality/checks.py`; the silver events job logs how many each rule left out), and each silver job checks after writing that its key is unique in the days written, failing otherwise (6.4b). The rows that fail the rules go to a quarantine table, whole and with their reasons (6.5, `s3a://quarantine/events`, by arrival day, a bucket of its own: they carry personal data). Gold has started (6.6a, `jobs/gold/daily_sales.py` -> `s3a://gold/daily_sales`: purchases and revenue per day, category and brand, from silver purchases; nulls labelled `unknown`) with each category's growth month over month (6.6b, `jobs/gold/monthly_category_growth.py`, from gold daily sales, rebuilt whole) and each month's top products per department and top customers (6.6c, `jobs/gold/top_products.py`, `top_customers.py`, whole months by `month`, ties sharing a place). Every job's `main()` is a list of named steps over shared helpers (6.6e: `lake.read_table`, `lake.read_back`, `window.first_day`, `with build_spark(...)`), after a fix that made them all treat a table without data files as empty (6.6d).

6.7 (more gold marts) skipped: they would repeat 6.6's concepts. 6.8 was already done along the way (`lake.overwrite_partitions`: `repartition` by the partition column before `partitionBy`, one file per partition).

Row counts are reconciled on each run (6.9, `quality/reconciliation.py`): bronze checks that it wrote every landing line it read, silver events that every bronze row it read was quarantined, left out as an older day's event, written or dropped as a duplicate; both fail otherwise. The counts are taken while the writes run (`DataFrame.observe`), with AQE's empty-relation rule excluded in `build_spark` so an empty write keeps them.

Step 7 so far: the table format is **Delta Lake** 4.5.0 (7.1: its jars in the image, `delta-spark` for the Python API, every session configured by `build_spark`, `check_lake` also writes and reads a Delta table); the layers are still plain Parquet.

**Next:** 7.2, migrate bronze / silver / gold to Delta. 5.7 (injected data issues) comes back before Step 8.

**Layout:**
```
.devcontainer/         Dockerfile + devcontainer.json (Python 3.13, Java 21, uv)
pyproject.toml         distribution `sales-pipeline` + uv workspace root (members `sources/*`), isort,
                       black, ruff and pytest config for all of them
docker-compose.yml     project `sales-pipeline`: rustfs (named volume lake-data) + one-shot storage-init
                       (buckets landing / bronze / silver / gold / quarantine; lifecycle rule: landing objects expire
                       after LANDING_RETENTION_DAYS, default 7) + producer (image built from
                       sources/producer/Dockerfile; source files bind-mounted read-only, named volume
                       producer-state; restart on-failure) + scheduler (the devcontainer image, repo
                       mounted read-only, venv in volume scheduler-venv, mem_limit 6g, stop_grace_period
                       2m); subnet 172.30.215.0/24
.dockerignore          allowlist for images built from the repo root (only the producer's files; never data/)
src/sales_pipeline/    the package, installed in editable mode by `uv sync`:
  config.py              Settings from SALES_PIPELINE_* env vars (load_settings()), incl. lake endpoint
                         and credentials (secret excluded from repr); dataset paths (rees46_dir,
                         erp_db_path); lake tables (landing_events_uri, bronze_events_uri,
                         bronze_erp_uri, silver_events_uri, silver_sessions_uri,
                         silver_purchases_uri, quarantine_events_uri, gold_daily_sales_uri,
                         gold_monthly_category_growth_uri, gold_top_products_uri,
                         gold_top_customers_uri);
                         user_hash_salt (secret)
  logging_setup.py       configure_logging(): format + level of our Python logs
  lake.py                read_table() (a Parquet table, None when there is nothing yet: no table or
                         no data files); read_back() (what a job wrote, with its schema, from a
                         first partition on); overwrite_partitions() (Parquet, dynamic partition overwrite, one file per
                         partition); overwrite() (a small table rebuilt whole, one file); list_files() / delete() on any Spark-readable URI (Hadoop FileSystem)
  sources.py             read_erp_table(): an ERP table through JDBC, read-only, BIGINT ids via customSchema, `products`
                         in 4 partitions (ERP_TABLES, ERP_BIGINT_COLUMNS, ERP_PARTITIONED_READS)
  schemas.py             explicit StructTypes: LANDING_EVENT_SCHEMA (the landing events:
                         docs/data-contract.md in code)
  spark.py               build_spark(app_name): SparkSession factory, no hardcoded master, session
                         time zone UTC, AQE without AQEPropagateEmptyRelation (AQE_EXCLUDED_RULES:
                         it loses observed counts), Delta Lake's extension and catalog
                         (DELTA_OPTIONS); adds the jars (expand_jars) and the s3a options
                         (s3a_options)
  jobs/                  the pipeline's entrypoints, one main() per job, owning all I/O;
                         jobs/<layer>/<table>.py builds s3a://<layer>/<table>; each: KEY, its
                         readers, log_summary, main() (the steps)
    window.py              first_day(days): the first of the last N days, today (UTC) included
    bronze/events.py       landing -> bronze events: read_landing (text, last N arrival days),
                           counted (the lines, observed by the write), to_bronze,
                           lake.overwrite_partitions by _landing_date; reconcile (lines read = rows
                           written)
    bronze/erp.py          the ERP's 4 tables -> bronze/erp/<table>, + _snapshot_date (today) and
                           _ingested_at, lake.overwrite_partitions by _snapshot_date
    silver/events.py       bronze -> silver events: read_bronze (every row of the last N arrival
                           days), events_since (the events of the last N event days),
                           read_latest_snapshot (ERP products / categories), to_silver_events +
                           enrich_events, lake.overwrite_partitions by event_date; to_quarantine
                           -> s3a://quarantine/events by _landing_date; log_failures (rows per rule
                           quarantined), check_unique (event_id) on the days written, read back;
                           counted_arrivals / counted_events (observed by the two writes) and
                           reconcile_rows (bronze rows read = quarantined + valid of older event
                           days + valid of the window; those = silver events + duplicates)
    silver/sessions.py     silver events -> silver sessions: sessions_since (the events from the day
                           before the window, to_sessions, the visits started in the window),
                           lake.overwrite_partitions by session_date, check_unique (session_id)
    silver/purchases.py    silver events -> silver purchases: purchases_since (the events from the
                           day before the window, to_purchases, the purchases of the window),
                           lake.overwrite_partitions by event_date, check_unique (event_id)
    gold/daily_sales.py    silver purchases -> gold daily sales: sales_since (the purchase days of
                           the window; None without purchases, table or data files), daily_sales,
                           lake.overwrite_partitions by sale_date, check_unique (day, category, brand)
    gold/monthly_category_growth.py  gold daily sales -> monthly growth: read_daily_sales (every day;
                           None without a table or data files), monthly_category_growth,
                           lake.overwrite (whole, one file), check_unique (month, category)
    gold/top_products.py   silver purchases -> gold top products: purchases_of_months (every
                           purchase from the 1st of the window's first month), top_products,
                           lake.overwrite_partitions by month, check_unique (month, product)
    gold/top_customers.py  the same for top_customers, check_unique (month, user_hash)
  tools/                 run by hand now and then, not scheduled; each tool's code lives with it
    check_lake.py          lake smoke test: write 1000 rows to s3a://<bucket>/_lake_check-<id>, list,
                           read back (check_read_back: exceptAll both ways); the same as a Delta
                           table (<id>-delta: a commit in _delta_log, read back); delete both
    profile_source/        profile of data/source/rees46/*.csv.gz (python -m ...tools.profile_source)
      __main__.py            the entrypoint: reads once, repartition + persist (DISK_ONLY), then
                             show()s the profile tables
      source.py              read_rees46(): the source .csv.gz files as text + `file`
                             (REES46_COLUMNS, REES46_CSV_SCHEMA)
      profile.py             pure functions over the raw events: parse_events (try_* casts),
                             file_summary, time_order, column_profile (nulls / invalid / approx
                             distinct), duplicate_rows, price_stats, top_values
  transforms/            pure functions DataFrame -> DataFrame (the pipeline's business logic)
    bronze.py              to_bronze: landing lines -> contract fields (from_json, PERMISSIVE) + _raw,
                           _is_corrupt, _source_file, _landing_date / _landing_hour, _ingested_at
    silver.py              to_silver_events: the bronze rows passing quality.checks, deduplicated by event_id (re-sent) then
                           by CONTENT_COLUMNS (the source's identical rows), first delivered kept
                           (keep_first: row_number over a window), + event_date; enrich_events:
                           the ERP's category (broadcast join), category_l1..l4, clean_text (brand,
                           code), user_id -> user_hash (sha256 of salt + id)
    sessions.py            with_visits: each event tagged with its visit (each user's events of a
                           user_session cut after 30 minutes without an event: lag + running sum
                           over a window; session_id = sha256 of user, session and start);
                           to_sessions: one row per visit (start, end, duration, events by type,
                           revenue, converted)
    purchases.py           to_purchases: one row per purchase event, with_visits' session_id,
                           seconds_into_session, viewed_before / carted_before (the same product
                           earlier in the visit: max over a window framed up to the row before)
    gold.py                gold tables from silver purchases, unsorted, nulls labelled "unknown"
                           (label): daily_sales (purchases and revenue per sale_date x category x
                           brand: additive measures only); monthly_category_growth (per month x
                           category, the previous calendar month's revenue: lag over a window, kept
                           only if it is add_months(month, -1); growth with try_divide);
                           ranked (rank by revenue within groups, cut at `top`: ties share a
                           place); top_products (per month and department, a product's labels
                           from its last purchase: max of a struct), top_customers (per month)
  orchestration/         running the jobs on a cadence (APScheduler; the compose service `scheduler`)
    jobs.py                the job definitions: scheduled_jobs {<layer>.<table>: cron, UTC}
                           (bronze.events every 5 min, silver.events hourly, silver.sessions and
                           silver.purchases at :10, bronze.erp daily 03:00), default_args (max_instances=1, coalesce,
                           misfire_grace_time=None), run_job (a job as a subprocess, logs exit code)
    scheduler.py           only runs them: build_scheduler (CronTrigger.from_crontab, UTC, also at
                           startup, **default_args; one at a time), main() with SIGTERM
  quality/               data quality checks
    checks.py              the contract's rules on bronze event rows: event_rules (name, broken
                           condition), failures() (the rules a row breaks, a Column) / is_valid(),
                           with_failures (+ `_failures`, the names of the rules a row breaks:
                           corrupt, missing_<field>, unknown_event_type, negative_price,
                           malformed_price on the raw line, event_time_after_sent_at),
                           to_quarantine (the rows breaking a rule, whole, + `_failures`),
                           failure_counts (rows per rule); duplicate_keys, check_unique (raises
                           DuplicateKeyError: a key in more than one row of a table; logs the check)
    reconciliation.py      reconcile (rows read = the sum of where they went, a dropped part as the
                           difference, >= 0; logs one line or raises ReconciliationError)
tests/                 pytest suite
  conftest.py            session-scoped `spark` fixture (local[1], 1 shuffle partition, UTC, SQLite JDBC and Delta jars: TEST_JARS)
  test_smoke.py          the test setup itself works (JVM, fixture, chispa)
  test_config.py         defaults, env overrides, lake_uri, secret never in repr (pure Python)
  test_spark.py          expand_jars, s3a_options (pure Python); the session time zone is UTC, AQE's
                         excluded rule, Delta's options; a Delta table read back as written, an
                         empty one keeps its schema
  test_lake.py           overwrite_partitions replaces only the partitions written; overwrite replaces
                         the whole table with one file; list_files, delete; read_table (a table,
                         none, no data files); read_back (from a partition on, a write of no rows)
  test_sources.py        read_erp_table on a tiny SQLite file: bigint ids, 4 partitions without losing
                         rows, small tables in one go, empty table, read-only connection
  test_schemas.py        LANDING_EVENT_SCHEMA == the contract's "Fields" table; the contract's example
                         JSON reads exactly with it; a batch written by the producer too; ERP_TABLES
                         and ERP_BIGINT_COLUMNS == the ERP part's tables
  transforms/
    test_bronze.py           valid, broken, wrong-type, unknown-field, comma-price and empty lines
    test_silver.py           rows failing the checks dropped, a re-sent event, identical source rows (nulls
                             included), which copy is kept, a difference in any field (`make_bronze`);
                             enrichment: the ERP's category, a code-less ERP category, an unknown
                             product, levels, brand cleaning, the user hash (`enrich`)
    test_sessions.py         counts of a visit, the 30-minute cut (counted from the previous event),
                             users and sessions apart, no session, midnight, a stable session_id
                             (`make_events`)
    test_purchases.py        a purchase's columns and visit, the same session_id as the sessions,
                             what counts as before (another product, an earlier visit, another
                             user / session, after it), only purchases, none without a session
    test_gold.py             daily sales: each day / category / brand summed, unknown labels (two
                             code-less categories still apart), a free product, no purchases;
                             monthly growth: months summed and compared, a month without sales in
                             between (and across a year), each category with itself, from 0 revenue;
                             rankings: per month and department, only the top, ties at and above
                             the cut, labels of the last purchase, customers' distinct products
  quality/
    test_checks.py           one case per rule (each required field, each event type, raw price
                             tokens, late vs sent before it happened), a corrupt row's single
                             reason, several rules at once, the quarantine, the counts;
                             duplicate keys (one or
                             several columns, nulls), check_unique's message
    test_reconciliation.py   sums that add up (logged), a row lost or too many, dropped rows as the
                             difference, more out than in
  orchestration/
    test_jobs.py             every scheduled job is a job module, every cron parses; run_job's
                             command and exit code
    test_scheduler.py        next fire time of each cron, run at startup, overlap rules, a wrong cron
                             fails at startup (the scheduler isn't started)
  jobs/
    test_window.py           first_day counts today, in UTC
    bronze/test_events.py    read_landing on local folders: the day window, an empty landing;
                             counted: the lines of the days read, empty ones too, none in the days
    silver/test_events.py    read_bronze on a local table: every row of the recent arrival days
                             (late events, no event time), an empty bronze; events_since: the
                             recent event days; read_latest_snapshot: the latest day, none;
                             the counts observed by the writes (one row of each kind), reconciled,
                             a row missing from the quarantine, rows multiplied in silver, an
                             empty quarantine
    silver/test_sessions.py  sessions_since on a local table: a visit crossing into the window
                             is left out whole, older days not read, no events
    silver/test_purchases.py purchases_since: a purchase after midnight sees its visit's cart of
                             the day before, older purchases left out, older days not read, no events
    gold/test_daily_sales.py sales_since: only the window's days, no table, a table without data files
    gold/test_monthly_category_growth.py  read_daily_sales: every day, no table, no data files
    gold/test_rankings.py    purchases_of_months of both ranking jobs: whole months, no purchases
  tools/
    profile_source/test_profile.py  one case per profiling function, over raw text events
                             (`make_raw`)
sources/               the simulated source systems: outside the data platform, separate packages of
                       the uv workspace, never importing sales_pipeline (the contract is the link)
  producer/              `rees46-producer` (boto3, no pyspark), console script `rees46-producer`
    Dockerfile             two stages: uv builds /opt/venv with only this package (from the root's
                           uv.lock); the final python:3.13-slim image gets the venv, a non-root user, /state
    src/rees46_producer/
      config.py            Settings from PRODUCER_* env vars (source dir, state path, speedup, flush
                           interval, lake endpoint and credentials; secret excluded from repr)
      producer.py          source rows in time order -> one gzipped JSON Lines object per flush in
                           s3://landing/events/; position in a local JSON file; the sink is a function
                           (key, bytes), so tests use a dict
    tests/                 config; source order and resume, event format, pacing with a fake clock,
                           restart, position file (pure Python)
  erp/                   `simulated-erp` (pyspark), console script `build-erp`
    src/simulated_erp/
      database.py          the ERP's own schema (SCHEMA_SQL, TABLES), create_database(),
                           foreign_key_violations(), jdbc_url() + JDBC_PROPERTIES (sqlite3, no Spark)
      tables.py            the tables from the events: product_catalog, categories (most specific of
                           CATEGORY_RULES, a non-equi join), suppliers, products (hash draws), shipping_rates
      build.py             reads the source (typed CSV), catalog (cached; first category seen, most
                           frequent brand, highest price) -> 4 tables -> SQLite via JDBC (schema first,
                           then append), FK check, read back, summary per department
    tests/                 conftest (own `spark` fixture); database (sqlite3); tables (rules, catalog,
                           categories, products, suppliers, shipping brackets)
docs/
  data-contract.md       the landing events: layout, fields (types, nullability, rules), delivery
                         guarantees, known data issues. Change it together with LANDING_EVENT_SCHEMA.
                         Second part: the ERP database's tables
scripts/               helper scripts outside the package (no Spark)
  download_rees46.py     gets the REES46 monthly .csv.gz files (idempotent, size + SHA-256 pinned)
data/                  local data root; contents gitignored (`data/*` + `!data/.gitkeep`)
  source/rees46/         REES46 source files (2019-{Oct,Nov,Dec}.csv.gz, 7.6 GB, 177.5M lines; 24 GB
                         as CSV): the "source system"
  source/erp/erp.db      the simulated ERP (SQLite, built by build-erp): another source system
  producer/state.json    the replay producer's position (file, line, batch counter)
TODO.md                roadmap
```

**Formatting / lint:** `isort` + `black` format (in that order), `ruff` lints (dev dependencies).

## Decision log

Append one line per decision (date, what, why).

- 2026-12-08: Roadmap in `TODO.md`, one substep per commit, to evolve the project gradually.
- 2026-12-08: Everything in the repo in English.
- 2026-12-08: Object storage will be **RustFS** (S3-compatible, Apache 2.0), not MinIO: MinIO stopped publishing community images. Same choice as `D:\bigdata-context-experiments`. SeaweedFS is the fallback if `s3a` hits compatibility issues.
- 2026-12-08: Object storage comes in **Step 5** (with the producer), not Step 10: the producer writes straight to the `landing` bucket, avoiding many small files on a Windows bind mount.
- 2026-12-08: Keep `.devcontainer/` for now: it is the only environment with Java 17+ for PySpark 4.x (the Windows host has Java 8 and no winutils). Revisit when jobs run on the Spark cluster in Docker (Step 10).
- 2026-12-08: Ruff replaces black + isort (one tool, faster, also lints); dev-only dependency. Distribution renamed to `sales-pipeline` (matches the `sales_pipeline` package of Step 2).
- 2026-12-08: pre-commit hooks and GitHub Actions CI dropped as overkill for a solo learning project; kept as suggestions in `TODO.md`.
- 2026-12-08: Build backend `uv_build` (uv's own, zero config for the src layout); the project is now a real installable package instead of a "virtual" one.
- 2026-12-08: Step 2 done as a behavior-preserving refactor: generated data and the 5 analyses verified identical to the original scripts. Only intended changes: data under `data/`, driver memory 4g for every job, cores chosen via `SALES_PIPELINE_SPARK_MASTER` instead of a positional argument, and `--keep-ui` replacing the blocking `input()`.
- 2026-12-08: Tests with pytest + chispa (dev deps). chispa 0.12 verified to work with PySpark 4.2 (detects and reports differences).
- 2026-12-08: The analytics tests pin current behavior, including two quirks worth knowing: month-over-month growth compares with the previous month **that had sales** (a gap month is skipped, not treated as zero), and `mom_growth_pct` comes out as `decimal(26,2)` (decimal arithmetic widens the type).
- 2026-12-08: Spark's JSON reader coerces malformed money silently (`"12,50"` → `1250.00`, even in FAILFAST), so bronze can't rely on the typed schema to detect it: money is validated on the raw event text (TODO 6.1 / 6.4).
- 2026-12-08: Compose stack `sales-pipeline`: RustFS 1.0.6 and aws-cli 2.43.2 (same pinned versions as `D:\bigdata-context-experiments`, already on this machine), subnet `172.30.215.0/24`, host ports 9100/9101, named volume. Local credentials in the compose with `${LAKE_ACCESS_KEY:-...}` defaults, overridable by env / `.env`. Verified: healthy, 4 buckets, idempotent re-run, controllable from the devcontainer.
- 2026-12-08: The devcontainer reaches RustFS through `host.docker.internal:9100` instead of joining the compose network: no coupling (the devcontainer starts even when the stack is down, and the stack can be recreated freely). Verified from a container on the default bridge: health 200, SigV4-signed bucket listing with the config credentials, 403 with a wrong secret.
- 2026-12-08: s3a on RustFS works (no need for the SeaweedFS fallback): `check_lake` writes, lists, reads back identical data and deletes. Jars baked into the image (hadoop-aws 3.5.0 + AWS SDK bundle 2.35.4 + analyticsaccelerator 1.3.1, SHA-1 verified) and pointed to by `SALES_PIPELINE_SPARK_JARS`, instead of `spark.jars.packages`. Default committer kept for now (rename-based, slow with many files); magic committer is TODO 9.7.
- 2026-12-09: **Source: the REES46 e-commerce events dataset** (Oct + Nov 2019, ~110M rows, ~14.7 GB CSV per third-party counts, to be confirmed in 4.1 / 4.2), chosen over NYC Taxi for being e-commerce and already an event stream. Step 4 gets it, profiles it with Spark and writes its data contract; a small producer (Step 5) replays it into `landing` as if happening now. Steps 6–11 planned around it (funnel, sessions, product price SCD2, real skew); the flat synthetic dataset of Step 2 is retired in 6.10.
- 2026-12-09: Keep supporting code minimal (rule under "How we work"): the producer is a replay of the dataset, a few dozen lines, no generation logic. The project is a single package (no uv workspace) until a second one is really needed.
- 2026-12-10: REES46 downloaded from the publisher's host (`data.rees46.com`, one `.csv.gz` per month), not Kaggle (needs an account and API token) nor the Hugging Face mirror (a single 14.8 GB uncompressed CSV of Oct + Nov). **Three months, Oct-Dec 2019** (177,493,621 lines, 7.58 GB gzipped, 24.03 GB as CSV, measured): enough to replay for a long time; the other months (to Apr 2020) aren't worth the extra complexity. Files kept gzipped (Spark reads them directly; being non-splittable is a 4.2 lesson). No published checksums: size + SHA-256 measured on 2026-12-10 and pinned in the script.
- 2026-12-10: Source profiled (4.2) with one Spark job over the raw text (every CSV column a string, `try_*` casts), so it reports invalid values instead of failing or silently nulling them. Read once + `repartition` + `persist(DISK_ONLY)` instead of one pass per question over the gzipped files (one core per file). Kept as a one-off tool (91 min); not optimised further (typed cache, hashed duplicate keys) because the bronze layer replaces the `.csv.gz` reads in Step 6.
- 2026-12-10: Data contract v1 of the landing events (`docs/data-contract.md`), from the 4.2 findings. `event_id` = `<source month>:<line>` (readable, traceable to the source row, stable when re-sent); `event_time` shifted into the replay plus `sent_at` per batch; `price` a JSON number with at most 2 decimals (validated on the raw line in bronze, because the JSON reader coerces); landing partitioned by arrival time; at-least-once delivery, dedup by `event_id`. The source's own exact duplicates get distinct `event_id`s, so silver also dedups by content. `remove_from_cart` stays an allowed value (documented by the source) though never observed. A test keeps the contract's table and `LANDING_EVENT_SCHEMA` equal.
- 2026-12-10: Costs come from a **second source**, a simulated ERP (SQLite: categories, suppliers, products with cost / weight / dimensions, the carrier's shipping price brackets; TODO 4.4), not from new fields in the events: in a real company the clickstream never carries costs. Shipping is per product, from its billable weight (max of real and volumetric weight) and the carrier's brackets, not a flat rate per category. Built by a deterministic Spark job (hashes, no saved random state), ingested to bronze by JDBC (6.1b, pull-based, daily snapshots) and joined in gold (profitability mart, 6.7). SQLite instead of Postgres: a file, no extra container. Updates over time (incremental JDBC, SCD2 on costs) stay a suggestion.
- 2026-12-10: The synthetic flat sales dataset (`generate_data`, `analyze_sales`, `transforms/sales_analytics.py`, `SALES_SCHEMA`, `make_sales`, `Settings.sales_path`) retired now, ahead of 6.10, instead of after gold rebuilds its analyses: it no longer matched the project's data, and the git history keeps it as a reference. Accepted cost: no analysis job until 6.6.
- 2026-12-10: Orchestration (10.5) with **APScheduler** in a `scheduler` service of the compose, not Airflow / Dagster / Prefect: same cadence-based runs (ERP snapshot daily, bronze every few minutes, silver / gold hourly) without a whole extra stack. Each run is a separate process. The ERP is pulled daily as a snapshot even though our simulated ERP never changes: in a real company prices, costs and carrier rates do.
- 2026-12-10: ERP built (4.4): 239,718 products, 1,141 categories, 50 suppliers, 6 shipping brackets, in ~8 min (one pass over the .csv.gz); two builds compared row by row: identical. A product's category is the **first** one it was seen with, not the most frequent: December reclassifies 60% of the products seen before, often absurdly (found because a phone came out weighing 83 kg as a "refrigerator"), so the ERP is the master data for product categories (6.2). Weights to the gram, so products of a narrow range still differ. List price = highest price seen; 2,636 products only ever seen at price 0 get cost 0. The ERP schema is created with SQL by the ERP itself (Spark can't create SQLite tables, see "Spark guidelines").
- 2026-12-11: Replay producer (5.5) as a module of the package (`sales_pipeline/producer.py`, ~300 lines, much of it docstrings and comments), plain Python + **boto3** (the standard S3 client; no Spark, no pyspark import, so its image can skip pyspark in 5.6). Paced by the clock: at each flush it sends every row whose source time the replay has reached (`source_start + elapsed x speedup`), so there is no sleep per event and a batch is whatever is due. Fixed cadence (the build + upload time counts toward the interval): found while checking, at 600x a 100K-event batch took ~5 s and the latency reached 12 s with a 5 s interval; now max = the interval. A restart resumes from the saved line but **re-anchors the clock** at the next row (downtime skipped, not caught up in a burst that would break the latency guarantee). Exits when the source is exhausted. Verified on RustFS: 1,263,005 events at 600x, stopped with SIGTERM (exit 0 in 2 s) and resumed (skipping 1.2M lines took ~1 s): read back by Spark with `LANDING_EVENT_SCHEMA` in FAILFAST, every event equal to its source row, event_ids contiguous with no duplicate, time shift exact to the millisecond, ~25K events/s.
- 2026-12-11: The simulated source systems moved out of the pipeline package into a **uv workspace**: `sources/producer` (`rees46-producer`: boto3 only, its own `PRODUCER_*` settings, console script) and `sources/erp` (`simulated-erp`: pyspark, console script `build-erp`). `sales_pipeline` keeps only the data platform. Why: they are not the pipeline (they play systems outside it), they need different dependencies (the producer's image in 5.6 gets no pyspark: `uv sync --package rees46-producer`), and one package was becoming a store of everything. Neither imports `sales_pipeline` (the ERP got its own 15-line Spark session and a typed CSV read instead of `read_rees46` + `parse_events`); the pipeline imports the producer only in a dev-only contract test (`tests/test_schemas.py`). Refactor verified: the ERP rebuilt with the moved code is identical to the old one row by row, the test suites and planted bugs still pass / get caught, and the producer's console script ran against RustFS.
- 2026-12-11: Producer as a compose service (5.6). Image from the repo root (the workspace's `uv.lock` is there) with an allowlist `.dockerignore` (context: 552 bytes instead of the 7.6 GB `data/`); two stages, so the final image has the venv (38 MB, boto3) but not uv (41 MB); non-root user. Only the producer's own `pyproject.toml` is needed: `uv sync --frozen --package` reads the lock without the other members' files (checked). `restart: on-failure` (it exits 0 when the source is done) and `depends_on: storage-init: service_completed_successfully`. Starts with `docker compose up -d` like the rest of the stack, at real time by default. Verified: stop / start resume from the volume; with RustFS stopped, boto3 retried ~30 s, the process died (exit 1), Docker restarted it, and it resumed once the lake was back; read back by Spark: 1,245,594 events, `event_id`s contiguous, no duplicate, latency <= the interval.
- 2026-12-11: 5.7 (injected data issues: re-sent batches, late events, malformed values) deferred by the maintainer: it only pays off once bronze / silver exist to face them; back to it before Step 8. The contract marks those issues as planned.
- 2026-12-11: Landing retention (5.8) as an S3 lifecycle rule set by `storage-init` (expire after `LANDING_RETENTION_DAYS`, default 7), not a cleanup job: the store does it, like on AWS. landing is a buffer; bronze keeps the history. Verified that RustFS 1.0.6 applies it (a past-date rule deleted its objects in ~15 s; the 7-day rule shows in each object's `x-amz-expiration`).
- 2026-12-11: Bronze (6.1) partitioned by **arrival day** (`_landing_date`), not ingestion date: re-running a day rewrites its partition (dynamic overwrite) instead of appending a copy, so the job is idempotent without tracking which files it has seen. Each run re-reads the last `--days` (2) arrival days of landing: simple, never misses a late or around-midnight batch, and cheap at real time (~1.4M events/day); file tracking is Step 8. Landing read as **text + `from_json`** rather than the JSON reader, to keep every raw line (`_raw`) and flag `_is_corrupt` while parsing the contract's fields best-effort; bronze judges nothing (quality checks are 6.4).
- 2026-12-11: ERP into bronze (6.1b): one reader for every table (`sources.read_erp_table`), a full snapshot per table per day under `_snapshot_date` (idempotent per day, every day kept), the connection read-only (`open_mode=1`). Ids read as `bigint` through `customSchema` (they arrive as `decimal(20,0)` otherwise). `products` read in 4 partitions to learn the partitioned JDBC read, though at 240K rows from a local file it makes no real difference (~11 s for the table, write included). The dynamic-partition-overwrite write is now one helper for both bronze jobs (`lake.overwrite_partitions`).
- 2026-12-11: Scheduler pulled forward from 10.5 to 6.1c (maintainer's call: see bronze and the ERP ingest run on their own before silver), in a reduced form: APScheduler in a compose service that reuses the devcontainer image with the repo mounted read-only, each job a subprocess with local Spark, one at a time. Rework accepted for 10.5 (cluster, `spark-submit`). `stop_grace_period: 2m` so `docker compose stop` lets a running job finish instead of killing it mid-commit (verified: exit 137 before, 0 after).
- 2026-12-11: Scheduler code split by the maintainer's taste: `orchestration/jobs.py` holds the job definitions (each job's cron, hard-coded next to it, plus `default_args`, the rules every job runs under, Airflow-style) and `orchestration/scheduler.py` only builds and runs the scheduler. Cron expressions (UTC) because one string reads at a glance (`CronTrigger.from_crontab`); in code, not env vars: when a job runs is part of its definition, changed in a commit. A `jobs.py` next to the `jobs/` package would clash, hence the `orchestration` package.
- 2026-12-14: Silver events (6.2a, the base; enrichment with the ERP is 6.2b) partitioned by **event day** (`event_date`, UTC), not arrival day like bronze: analyses ask about when things happened. Rebuilt like bronze, a window of recent days with dynamic partition overwrite (`--days`, 2), reading bronze from the window's first arrival day and writing only the window's event days. Two dedups, each keeping the first delivered (`row_number`, deterministic): by `event_id` (re-sent events, which our producer may re-time on restart) and by all the other fields (the source's own identical rows, with distinct ids). Compared field by field instead of a hash: exact, and nothing stored until something needs it (MERGE, 7.3). Rows silver can't use (corrupt, no `event_id` / `event_time`) are left in bronze until the quarantine (6.5). Session time zone pinned to UTC in `build_spark`. Scheduled hourly.

- 2026-12-14: Silver enrichment (6.2b) in the same job as 6.2a (`enrich_events` after `to_silver_events`): the ERP's category (latest snapshot in bronze; master data changes slowly), with the event's own only for products the ERP doesn't know, and never its code to fill an ERP category without one. `user_id` replaced by sha256(salt + id) with a secret salt setting: a bare hash of an integer id is reversible by hashing every id. HMAC would be the textbook keyed hash; Spark has no built-in one, and with a secret salt the plain concatenation is enough here. Nulls stay nulls in silver (labels like "unknown" are for gold). Category levels as four columns (the ERP's deepest code). Broadcast hint on the ERP side, because Spark's own estimate would plan a sort-merge join.
- 2026-12-14: Silver sessions (6.3a) as **visits**: each user's events of a `user_session` cut after 30 minutes without an event (the usual web analytics rule), not the source's session id as is: in October some ids come back days later (17,086 span over 24 hours, up to 30 days), which would make "session duration" meaningless and could never fit a rebuild window; cut, the longest visit lasts 7.5 hours (9.24M ids -> 9.44M visits). One row per visit in `s3a://silver/sessions`, partitioned by the day it started, rebuilt like the events (last `--days`, dynamic partition overwrite), reading one more day of events so a visit crossing midnight is whole (checked on October 1-3: identical to a computation over all the days; without that day 69 visits of the 3rd came out wrong). `session_id` = sha256 of user, session and start, stable whichever older visits a run reads. Scheduled at :10, after the events job (:00), a time gap standing in for the dependency (cron has no "after that job"). 6.3 split in two: purchases (6.3b) come next, in the same job.
- 2026-12-16: Layout by layer and table, and tools apart (2.11, a refactor; the maintainer's request): `jobs/<layer>/<table>.py` builds `s3a://<layer>/<table>` (`bronze/events`, `bronze/erp`, `silver/events`, `silver/sessions`; scheduler names `<layer>.<table>`), instead of verb names (`ingest_bronze`, `build_silver_events`). Named after what a job produces, not the hop it makes: "bronze into silver" can't tell apart two silver tables, nor name a silver -> silver job like sessions, and every gold mart will be one more file. "Ingest" is kept for what it means (bringing data in), in the docstrings. The hand-run tools (`check_lake`, `profile_source`) moved to `tools/`, each with its own code (profiling functions, the REES46 CSV reader and schema left `transforms/`, `sources.py`, `schemas.py`): what is in `jobs/` is what runs in production. One job per table, so 6.3b's purchases get their own job instead of joining the sessions one. Renamed now because it is cheap: in production a job's name is in the orchestrator's history, alerts and dashboards.
- 2026-12-16: Silver purchases (6.3b) in their own job (`jobs/silver/purchases.py`, one job per table since 2.11), one row per purchase event: the source has no baskets (76 pairs of purchases in October share a session and a second), so each is an order line, by the day it happened. Each knows its visit by tagging the events with the same function the sessions use (`with_visits`, extracted from `to_sessions`, which stayed identical on October 1-3), not by a time-range join with the sessions table: the same `session_id` by construction and no dependency between the two jobs. What led to the purchase comes from a window over the visit's events of that product, framed up to the row before. A purchase without a `user_session` is kept (a sale all the same) with its visit's columns null.
- 2026-12-17: Data quality checks (6.4) split in two: the row rules gate what enters silver (6.4a), the unique keys are checked on the tables written (6.4b). The row rules are the contract's (`quality/checks.py`), applied by silver events to the bronze rows instead of its own "usable" filter, rather than a report next to an unchanged silver: a check that only reports would let `"12,50"`, parsed as 1250.00, into silver. Each row gets `_failures`, every rule it breaks by name (an array, not a flag: the quarantine of 6.5 keeps the reasons); a corrupt row gets that reason alone (its nulls are unreadable, not missing). The required fields come from `LANDING_EVENT_SCHEMA`'s nullability, so the contract has one source. `event_time` gets only the contract's bound (not after `sent_at`): a late event is valid, so there is no lower bound. Rows that fail are only counted and logged (a warning per rule) until 6.5 writes them.
- 2026-12-17: Unique keys (6.4b) checked by each silver job on the days it has just written, read back (`event_id` in events and purchases, `session_id` in sessions): a duplicate raises `DuplicateKeyError` and the job exits 1, rather than a warning, because unlike a bad input row it means the table itself is wrong (a bug); the message names the table, how many values and the first five. Checked after the write and not before it, on what is really in the table (the write's own behavior included) at the cost of a read; with plain Parquet the bad days stay written until a good run rewrites them (write-audit-publish needs a table format, Step 7). Only the days written are compared: an event re-sent into another day than its first copy is beyond this check (upserts by key, 7.3). Nulls count as a value (two null keys are a duplicate), as in groupBy.
- 2026-12-17: Quarantine (6.5): the bronze event rows failing the checks, whole and with their `_failures`, in `s3a://quarantine/events`, partitioned by `_landing_date` (a broken row may have no event time). A bucket of its own, not `silver/`: the rows are bronze rows, with the `user_id` silver hashes and the raw line, so silver stays free of personal data and the quarantine can get its own access and retention; hashing or dropping `_raw` would take away what an investigation needs. Written by the silver events job as its second output (an exception to one job per table), since the same check splits the rows between the two tables. The job now reads every row of the window's arrival days (the quarantine rebuilds those days) and silver keeps its event days after that (`events_since`), replacing 6.4a's null tweak; silver verified identical to the previous job on the stack's data (111,907 events). Reprocessing fixed rows stays with 5.7.
- 2026-12-18: Gold (6.6) split in three: daily sales (6.6a), monthly growth by category (6.6b), monthly rankings of products and customers (6.6c), all from silver purchases (or gold), nulls labelled `unknown` there and not in silver. `gold.daily_sales` (6.6a) is one row per day x category (`category_id`, so code-less categories stay apart, with `category_code` and `category_l1`) x brand with only additive measures (purchases, revenue): one table rolls up to category, brand or month by summing, while distinct buyers or average ticket would double count across rows and are computed from the purchases when queried. Rebuilt the last N days by `sale_date` like silver, its key checked after writing (6.4b's `check_unique`); no sort in the transform (a written table has no row order). Scheduled at :20, after silver purchases. Verified on the stack against an independent SQL over silver purchases: 2,188 rows, 0 differences both ways.
- 2026-12-18: Gold monthly category growth (6.6b) compares each month with the previous **calendar** month, null when the category sold nothing then (or only free products), instead of the retired analysis' previous month with sales: a growth over two months reads as monthly and isn't. Built from gold daily sales (summed per month: its measures are additive) and rebuilt whole each run into one unpartitioned file (`lake.overwrite`), rather than a window of recent days: a month's growth depends on the month before, and the table is a few thousand rows a month. Not atomic with plain Parquet (readers can catch it empty mid-write; Step 7). The latest month is the month to date, documented rather than flagged. Growth as a `double` percent rounded to 2 decimals: a ratio, not money. Verified on Oct-Dec 2019's 2.8M purchases against an independent self-join: 0 differences.
- 2026-12-18: Gold rankings (6.6c): the top 10 products of each month within their department and the top 100 customers of each month, by revenue, from silver purchases (a ranking needs the product / customer, which daily sales doesn't keep). Ties by `rank`: tied rows share a place and a tie at the cut keeps them all, rather than `row_number` dropping some by an arbitrary order or `dense_rank` letting more rows above the cut; the table can have more than N rows per group, stated in its docs. A product is ranked once a month, labelled by its last purchase (silver's category is the ERP's, stable, but brand comes from the event). Rebuilt by whole months, partitioned by `month`: each run reads every purchase from the 1st of its window's first month, since a month's ranking can't be added up from days. Customers stay as `user_hash` in gold. `--top` is a job argument (what the table holds, not where the job runs). Verified on Oct-Dec 2019 and on the stack against independent SQL: 0 differences.
- 2026-12-18: Jobs reviewed at the maintainer's request (TODO 6.6d / 6.6e): the same mechanics (reading a table that may not exist yet, reading back what was written, the summary, the key check) was copied into every job, and the copies had drifted: the gold jobs handled a table without data files, the silver and bronze ones didn't. Fixed first (6.6d, a behavior change, its own commit: every job reads its input as "nothing yet" on `PATH_NOT_FOUND` or `UNABLE_TO_INFER_SCHEMA`, and reads back with the schema written), then the refactor (6.6e) puts that mechanics in one place each, so a fix can't miss a copy again.
- 2026-12-18: Jobs as orchestrators of named steps (6.6e, a refactor): shared helpers only for what is the same mechanics in every job (`lake.read_table`, `lake.read_back`, `window.first_day`, `check_unique` logging its check, and `with build_spark(...)`, since a `SparkSession` is a context manager), while each job keeps what is its own as small named functions and constants (`KEY`, `log_summary`, its readers). Not a `Job` base class with read / transform / write methods: the jobs differ in shape (4 ERP tables, two outputs, a whole rebuild, whole months), and a template would hide the flow a reader follows top to bottom in `main()`; not a generic summary helper either (it would save two lines per job and make each call harder to read). Verified on a frozen input: the 13 tables the 9 jobs write equal before and after, row for row.
- 2026-12-21: New gold marts (6.7) split in five: funnel with cart abandonment, sessions, price changes, daily margins, supplier ranking with margin erosion. The funnel counts (visit, product) pairs, not events (no funnel) nor distinct sessions (not additive across categories). Cart abandonment joins the funnel (same grain); the `remove_from_cart` rate waits for 5.7, since the source never has that event. Profitability in two substeps (the joins first, the analyses on them after); price changes keep only the history of changes, leaving the SCD2 dimension to 9.2.
- 2026-12-21: 6.7 skipped (the maintainer's call, the same day as its split): the project's aim is learning the architecture and its concepts, not a production set of marts, and the five marts would repeat what 6.6 taught (grain and additive measures, `lag`, broadcast join, rankings). Its one new concept, the join by range of the billable weight with the shipping brackets, moved to 9.1 / 9.3 (where the ERP's costs reach `fact_purchases`); the marts went to "Suggestions". 6.8 ticked without code: `lake.overwrite_partitions` already repartitions by the partition column before `partitionBy` (since 6.1b), and every silver / gold table is partitioned by a date but the one rebuilt whole.
- 2026-12-21: Row count reconciliation (6.9) in the two jobs where rows pass through one by one: `bronze.events` (landing lines read = bronze rows written) and `silver.events` (bronze rows read = quarantined + valid of older event days + valid of the window; those = silver events + duplicates). Not in sessions, purchases or gold: they aggregate or select, so their rows don't map one to one (reconciling measures, e.g. revenue in gold = revenue in silver purchases, would be another check). Each part counted on its own, so a lost or extra row shows as a difference (a valid row without an event time, a quarantine write missing rows); the duplicates are the only part counted as the difference, checked only for not being negative, because counting them on their own means deduplicating twice. A mismatch fails the job (`ReconciliationError`), like a duplicate key: it is a bug, not bad input. The rows read are counted with `DataFrame.observe` during the writes, not with `count()` afterwards: no second pass over gzipped landing, and the same rows the write saw while the producer keeps adding batches. What was written is counted by reading it back (what is stored). Found on the stack: with AQE, an empty write (the quarantine, usually empty) lost the observed counts and the job failed; `build_spark` now excludes `AQEPropagateEmptyRelation` for every job (no other effect on results; empty branches still run, over no rows). Verified on the stack: both jobs reconcile, and silver's numbers equal plain counts over the tables (63,498 bronze rows = 0 + 0 + 63,498; 63,462 silver events + 36 duplicates).
- 2026-12-21: Keyword arguments in every call to our own functions with two or more arguments (2.12, a refactor; the maintainer's style). Done with an AST script over the repo (src, tests, scripts, sources): each positional argument of a call to a function defined in the repo got its parameter's name, 247 calls in 41 files; calls into libraries untouched, `*args` kept positional (Python can't name them). Not enforced in the signatures (a bare `*` would make the parameters keyword-only and Python would refuse positional calls): the convention is written in "Code conventions". Verified: a static check that every keyword names a parameter of the function called (the jobs' `main()` included, which tests don't call), no positional-only parameters, the 229 tests, and the 9 jobs plus `check_lake` run on the stack (exit 0).
- 2026-12-21: Formatters back to **isort + black** (1.5, the maintainer's habit: `isort .`, then `black .`, before each commit), reversing 1.1's ruff-only setup; ruff stays as the linter only, without its import rule (`I`), so imports have one owner (isort, `profile = "black"` so it never fights black). `ruff format` dropped: close to black but not identical, and two formatters would keep undoing each other. On the code formatted by ruff until now, isort changed nothing and black changed 3 files (same AST as before). Run by hand, like the rest of the checks: pre-commit hooks stay a suggestion.
- 2026-12-21: A blank line opens every function and class body, after the header or after the docstring, which stays glued to the header (1.6, the maintainer's style). Added by a script (AST for the definitions and docstrings, tokens for where a multi-line signature ends): 383 lines in 64 files, each file with the same AST. Black keeps such lines but never adds them, so the rule is in "Code conventions" and new code follows it by hand; no checker in the repo (supporting code kept minimal).
- 2026-12-21: **Delta Lake** as the table format (7.1), chosen by compatibility before taste: Delta 4.5.0 is built for Spark 4.2 (`delta-spark_4.2_2.13`), Iceberg had no runtime for Spark 4.2 yet. It also fits the project's minimal setup: tables by path (`s3a://silver/events`, as today), no catalog service. Jars baked into the image like the s3a ones (no internet at a job's start), only `delta-spark` + `delta-storage` (what Ivy resolves adds older duplicates of Spark's own jars); the `delta-spark` Python package pinned to the same version for `DeltaTable`. Every session is configured for Delta in `build_spark` (extension + catalog), the tests' too (`TEST_JARS`). Verified locally and on RustFS: every operation Step 7 needs (see "Spark guidelines"), `check_lake` with a Delta round trip, and the scheduled jobs (still writing Parquet) passing with the Delta session.
