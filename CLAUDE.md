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
- Docker inside the devcontainer (TODO 5.1): feature `docker-outside-of-docker` (`moby: false`, the base image is Debian 13 trixie). The `docker` / `docker compose` CLIs talk to the **host** daemon through the mounted socket, so containers started from the devcontainer are siblings on the host, not nested, and everything under "Docker on this machine" applies to them too. Bind mounts in compose files must use host paths: `${LOCAL_WORKSPACE_FOLDER}` (set in `remoteEnv`), not `/workspaces/...`; prefer named volumes. Verified in the real devcontainer: Docker client/server 29.10.1, Compose v5.8.1, same daemon as the host, full test suite passing. `.devcontainer/devcontainer-lock.json` (written by VS Code on rebuild) pins the exact feature version by digest: commit it, like `uv.lock`.
- Dependencies are managed with `uv` only (`uv add`, `uv add --dev`, `uv sync --frozen`); never `pip install`. `uv.lock` is committed.
- **s3a jars are baked into the devcontainer image** (TODO 5.4), in `/opt/spark/extra-jars/`: `hadoop-aws` 3.5.0 (must equal the Hadoop bundled with PySpark 4.2: `hadoop-client-api-3.5.0.jar`), AWS SDK `bundle` 2.35.4 (~650 MB) and `analyticsaccelerator-s3` 1.3.1, the versions hadoop-aws 3.5.0's POM declares. Downloaded at build time with SHA-1 verification; the image sets `SALES_PIPELINE_SPARK_JARS=/opt/spark/extra-jars/*.jar`. When PySpark is upgraded, check its Hadoop version and update the three `ARG`s together. Not `spark.jars.packages`: a job must not need internet (or 650 MB) to start.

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
  sales-pipeline-dev:local bash -c "uv sync --frozen -q && uv run --frozen python <script>"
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
uv sync --frozen                                   # install pinned deps
uv run python -m sales_pipeline.jobs.generate_data [--rows N] [--rows-per-partition N] [--output PATH]
                                                   # synthetic sales -> data/sales_parquet/ (default 20M rows)
uv run python -m sales_pipeline.jobs.analyze_sales [--input PATH] [--keep-ui]
                                                   # 5 analyses printed to stdout (cores: SALES_PIPELINE_SPARK_MASTER)

uv run ruff check .                                # lint
uv run ruff format .                               # format
uv run pytest                                      # tests (need Java 17+: devcontainer, or the container below)

uv run python -m sales_pipeline.jobs.check_lake    # smoke test: Spark writes/lists/reads/deletes on the lake
uv run python scripts/download_rees46.py [FILE ...] [--dest DIR]
                                                   # REES46 Oct-Dec 2019 (.csv.gz, ~7.6 GB) -> data/source/rees46/
                                                   # skips files already there; size + SHA-256 checked
uv run python -m sales_pipeline.jobs.profile_source [--input DIR] [--top N]
                                                   # profile of the source files to stdout (one-off, ~1.5 h,
                                                   # memory hungry: see "Spark guidelines")

docker compose up -d                               # RustFS (S3 API :9100, console :9101) + buckets
docker compose down                                # stop (volume lake-data kept; add -v to wipe the lake)
```

From the Windows host, run the tests in the devcontainer image (read-only mount, so no pytest cache):
`uv sync --frozen -q && uv run --frozen pytest -p no:cacheprovider -v` inside the `docker run` shown in "Running Spark from the Windows host".

Tooling notes:
- Packaging: `uv_build` backend, src layout: `src/sales_pipeline/` is what goes into the wheel. `uv sync` installs it in **editable** mode, so code changes need no reinstall; only changes to `pyproject.toml` need a new `uv sync`.
- Ruff config lives in `pyproject.toml` (line length 100, rules `E, F, I, UP, B`). Run lint + format before proposing a commit.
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
- Lake access (`s3a://`, verified on RustFS in 5.4): all `fs.s3a.*` options are set by `build_spark()` from `Settings` (`s3a_options()`); paths come from `Settings.lake_uri(bucket, ...)`; list / delete files with `sales_pipeline.lake` (Hadoop FileSystem through py4j). Gotchas:
  - `spark.jars` globs are only half supported (classpath yes, `addJar` no: "Jar ... not found"), so `build_spark()` expands them itself (`expand_jars()`).
  - S3 has no folders: deleting the last object under a prefix makes S3A leave an empty directory marker (`prefix/`) for the parent. Temporary data goes directly under the bucket root.
  - With the default committer, every output file is "renamed" (copy + delete) at commit: write time grows with the file count (1 file 5.4s, 16 files 20.0s). Mind the number of output files; the magic committer is TODO 9.7.
  - `python -m sales_pipeline.jobs.check_lake` is the end-to-end smoke test of the whole lake setup.
- Transformations are pure functions (`DataFrame -> DataFrame`) in `transforms/`, with all I/O kept in the jobs.
- Jobs get their session from `sales_pipeline.spark.build_spark(app_name)`; never build a `SparkSession` or call `.master()` in job code. The master comes from `SALES_PIPELINE_SPARK_MASTER`, `spark-submit --master`, or Spark's `local[*]` default.

## Job conventions

Every job in `src/sales_pipeline/jobs/` follows the same shape (see `generate_data.py`, `analyze_sales.py`):
- module docstring with the run command; run as `uv run python -m sales_pipeline.jobs.<job>`;
- `parse_args(argv=None)` with `argparse`, and `main(argv=None)`, so tests can call `main([...])`;
- `main()` order: `parse_args` → `configure_logging()` → `load_settings()` → `build_spark("<job-name>", settings)` → work inside `try:` … `finally: spark.stop()`;
- paths: a CLI argument (`--input` / `--output`) overrides the default derived from `Settings`;
- where the job runs (master, cores, memory) is never a job argument: it comes from config / spark-submit;
- business logic goes to `transforms/`; the job only reads, calls transforms, and writes or shows;
- results the job is meant to produce go to stdout (or storage); progress and timings go to the log;
- never block on user input by default (`--keep-ui` is opt-in and tolerates a missing stdin).

## Test conventions

- `pytest` + `chispa` (`assert_df_equality` shows which row/column differs). Config in `pyproject.toml` (`--import-mode=importlib`: tests import the installed package).
- One `spark` fixture for the whole run (`tests/conftest.py`, scope `session`): built with `build_spark()` and **explicit** `Settings` (never the caller's env), `local[1]`, 1 shuffle partition, time zone UTC. Tests must not change global session state.
- Test transforms with tiny hand-built DataFrames that state the case being tested; declare the expected schema as a DDL string (`"id int, value string"`) so types are exact.
- Sales input: the `make_sales(*overrides)` fixture builds a `SALES_SCHEMA` DataFrame from partial dicts over `DEFAULT_SALE` (a completed $100 laptop order in New York); each test only writes the fields its case is about.
- Compare whole results with `assert_df_equality(..., ignore_nullable=True)`: schema, values **and row order** (the sort is part of each analysis' contract).
- Tests mirror the package layout: `tests/transforms/test_sales_analytics.py` tests `sales_pipeline/transforms/sales_analytics.py`.
- Check that new tests can fail: plant a bug in a throwaway copy (e.g. drop a filter, flip a sort) and confirm a test catches it (done in 3.2: 8 of 8 planted bugs caught; 4.2: 10 of 10; 4.3: 7 of 7).
- Tests need Java 17+: they run in the devcontainer, not on the Windows host.

## Logging conventions

- No `print` in pipeline code: each module does `logger = logging.getLogger(__name__)` and logs with lazy %-formatting (`logger.info("Read %s rows", n)`). Each job's `main()` calls `configure_logging()` once, first thing.
- Exception: job modules (`jobs/*.py`) name their logger explicitly (`logging.getLogger("sales_pipeline.jobs.<job>")`), because they run as the entrypoint (`python -m`, spark-submit) where `__name__` is `"__main__"`.
- Data shown to the user on purpose (e.g. `DataFrame.show()` in an analysis job) is output, not logging; it stays on stdout. Logs go to stderr.
- Two log streams: ours (Python `logging`, `SALES_PIPELINE_LOG_LEVEL`) and Spark's (log4j in the JVM, set by `build_spark()` from `SALES_PIPELINE_SPARK_LOG_LEVEL`).
- Verified gotcha (PySpark 4.2): when the JVM is started from Python, Spark pins its console at WARN. `setLogLevel` / `spark.log.level` can make it quieter (`ERROR`, `OFF`) but never louder: `INFO` shows nothing more. Use the Spark UI to follow jobs.

## Configuration conventions

- All runtime settings live in `src/sales_pipeline/config.py`: env vars prefixed `SALES_PIPELINE_`, each with a default that works in the devcontainer. Add new settings there (and to the README table), never as constants scattered in jobs.
- Jobs call `load_settings()` at startup; nothing reads `os.environ` at import time.
- Dataset locations are strings derived from `data_dir` (properties on `Settings`), so they can become `s3a://` URIs in Step 5 without code changes.
- Secrets (`lake_secret_key`) are `field(repr=False)`: logging or printing `Settings` must never leak them. Any new secret setting follows the same rule (and gets a test in `tests/test_config.py`).
- Lake endpoint per place: devcontainer / host scripts → `http://host.docker.internal:9100` (default; the devcontainer is not on the compose network, so it goes through the published port); containers on the compose network (producer, Spark cluster) → `http://rustfs:9000` via `SALES_PIPELINE_LAKE_ENDPOINT`. `host.docker.internal` is provided by Docker Desktop; on a plain Linux Docker a container needs `--add-host=host.docker.internal:host-gateway`.
- The compose file reads the same `SALES_PIPELINE_LAKE_ACCESS_KEY` / `SALES_PIPELINE_LAKE_SECRET_KEY` as the pipeline: one setting, one name.

## Current state

_Update this section as steps are completed._

**Completed steps:** Step 1 (repo hygiene: ruff, README), Step 2 (project structure: package, config, Spark factory, logging, jobs, pure transforms), Step 3 (tests). From Step 5, 5.1–5.4 are done already (Docker in the devcontainer; RustFS + buckets via compose; lake endpoint and credentials in config; Spark ↔ RustFS via s3a, verified by `check_lake`).

From Step 4, 4.1–4.3 are done: REES46 downloaded (`scripts/download_rees46.py`), profiled (`jobs/profile_source.py`, findings under 4.2 in `TODO.md`) and its landing events described in `docs/data-contract.md` (`LANDING_EVENT_SCHEMA`).

**Next:** 4.4, the simulated ERP database (SQLite: categories, suppliers, products with cost / weight / dimensions, shipping price brackets) that enriches gold with profit and margins. Then the rest of Step 5, starting with the replay producer (5.5), which must deliver exactly what `docs/data-contract.md` says. Then the rest of Step 5: a small producer replaying it into `landing`. Until gold covers its analyses (6.10), the jobs still run on the original synthetic flat dataset below.

**Layout:**
```
.devcontainer/         Dockerfile + devcontainer.json (Python 3.13, Java 21, uv)
pyproject.toml         distribution `sales-pipeline`, ruff and pytest config
docker-compose.yml     project `sales-pipeline`: rustfs (named volume lake-data) + one-shot storage-init
                       (buckets landing / bronze / silver / gold); subnet 172.30.215.0/24
src/sales_pipeline/    the package, installed in editable mode by `uv sync`:
  config.py              Settings from SALES_PIPELINE_* env vars (load_settings()), incl. lake endpoint
                         and credentials (secret excluded from repr); dataset paths (sales_path,
                         rees46_dir)
  logging_setup.py       configure_logging(): format + level of our Python logs
  lake.py                list_files() / delete() on any Spark-readable URI (Hadoop FileSystem via py4j)
  schemas.py             explicit StructTypes: SALES_SCHEMA (the flat synthetic dataset);
                         REES46_COLUMNS + REES46_CSV_SCHEMA (the source CSV, every column as text);
                         LANDING_EVENT_SCHEMA (the landing events: docs/data-contract.md in code)
  spark.py               build_spark(app_name): SparkSession factory, no hardcoded master; adds the
                         jars (expand_jars) and the s3a options (s3a_options)
  jobs/                  entrypoints, one main() per job, owning all I/O
    generate_data.py       synthetic flat sales -> data/sales_parquet/ (build_sales() + check_schema() + main())
    analyze_sales.py       reads data/sales_parquet/ with SALES_SCHEMA, show()s the 5 analyses, --keep-ui
    check_lake.py          lake smoke test: write 1000 rows to s3a://<bucket>/_lake_check-<id>, list,
                           read back (exceptAll both ways), delete
    profile_source.py      profile of data/source/rees46/*.csv.gz: reads once, repartition + persist
                           (DISK_ONLY), then show()s the source_profile tables
  transforms/            pure functions DataFrame -> DataFrame
    sales_analytics.py     the 5 analyses over SALES_SCHEMA: revenue_by_city, top_products_by_country,
                           monthly_revenue_by_category, channel_status_rates, top_customers
                           (+ completed_orders); each takes the raw sales and filters what it needs
    source_profile.py      profiling of the raw REES46 events: parse_events (try_* casts), file_summary,
                           time_order, column_profile (nulls / invalid / approx distinct),
                           duplicate_rows, price_stats, top_values
  quality/               data quality checks (empty until Step 6)
tests/                 pytest suite
  conftest.py            session-scoped `spark` fixture (local[1], 1 shuffle partition, UTC) + `make_sales`
  test_smoke.py          the test setup itself works (JVM, fixture, chispa)
  test_config.py         defaults, env overrides, lake_uri, secret never in repr (pure Python)
  test_spark.py          expand_jars, s3a_options (pure Python)
  test_schemas.py        LANDING_EVENT_SCHEMA == the contract's "Fields" table; the contract's example
                         JSON reads exactly with it
  transforms/
    test_sales_analytics.py  one or two cases per analysis (filters, ranking, month boundaries, rates)
    test_source_profile.py   one case per profiling function, over raw text events (`make_raw`)
docs/
  data-contract.md       the landing events: layout, fields (types, nullability, rules), delivery
                         guarantees, known data issues. Change it together with LANDING_EVENT_SCHEMA
scripts/               helper scripts outside the package (no Spark)
  download_rees46.py     gets the REES46 monthly .csv.gz files (idempotent, size + SHA-256 pinned)
data/                  local data root; contents gitignored (`data/*` + `!data/.gitkeep`)
  sales_parquet/         generated flat sales (the maintainer's copy: ~2.8 GB, 100 files)
  source/rees46/         REES46 source files (2019-{Oct,Nov,Dec}.csv.gz, 7.6 GB, 177.5M lines; 24 GB
                         as CSV): the "source system"
TODO.md                roadmap
```

**Current sales schema** (flat, one row per order, written by `jobs/generate_data.py`; deterministic: fixed seeds per column, so the same `--rows` / `--rows-per-partition` give identical data — verified identical to the pre-refactor script):
`order_id`, `order_ts`, `city`, `state`, `country`, `product`, `category`, `channel`, `customer_id` (nullable: anonymous store purchases), `quantity`, `unit_price`, `discount_pct`, `total_amount`, `payment_method` (~2% null), `status` (completed / cancelled / returned).
`customer_id` is deliberately skewed (a few customers place most orders).
Declared as `SALES_SCHEMA` in `src/sales_pipeline/schemas.py`. Its nullability is the business contract: only `customer_id` and `payment_method` may be null. The Parquet files mark `order_ts`, `quantity`, `unit_price` and `total_amount` as nullable too, but only because Spark infers nullability through casts; they are never null. Timestamps are written as legacy `INT96` (Spark's default `spark.sql.parquet.outputTimestampType`).

**Formatting / lint:** `ruff` (dev dependency).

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
