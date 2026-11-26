# CLAUDE.md — working rules for this repository

Read this before changing anything. It records decisions that are already justified in `docs/`
and must not be silently reversed.

## What this project is

A Big Data **observability platform for data quality** over the US Accidents (2016–2023) dataset
(~7.7M rows, 46 columns, 2.9 GB CSV). It is a university project, graded on the **justification of
the technical choices** as much as on the code. Every design decision must end up written in `docs/`.

It is **not** an ETL pipeline. The deliverable is a system that measures quality, detects anomalies
and drift, raises alerts, notifies the critical ones, and feeds a Power BI dashboard and a generated
pipeline explorer.

## Languages

- Code, comments, docstrings, commit messages, `README.md`: **English**
- Project documentation in `docs/`: **French**
- User-facing output of the notifier (email subject and body): **French**; column, detector and
  metric names stay as identifiers and are never translated.

## Non-negotiable design decisions

Changing any of these breaks the point of the project. If a change seems necessary, say so and ask
rather than doing it.

1. **The bronze layer stores every column as `string`.** Do not enable `inferSchema`, do not impose a
   typed schema on the raw read. The project measures *format and type conformity*, which is only
   possible on the raw text. With type inference, one bad value retypes a whole column; with an
   imposed schema, bad values become `NULL` and are indistinguishable from genuinely missing ones.
2. **`spark.sql.ansi.enabled=false`** (set in `src/common/spark.py`). Spark 4 defaults to ANSI mode,
   where an invalid cast raises. We need an invalid cast to return `NULL` so it can be *counted*.
3. **Partitioning by `start_year`/`start_month`** derived from `start_time`. The dataset has no
   ingestion timestamp, so event time is what orders the data and defines the micro-batches
   (one batch = one month; **87 batches**, January 2016 → March 2023).
4. **Rows with an unreadable `start_time` are kept**, in the `__HIVE_DEFAULT_PARTITION__` partition.
   They are themselves a quality defect to be measured, never dropped.
5. **Presence and readability are different measurements.** "Missing" = null or blank.
   "Unreadable" = present but fails to cast to its expected type. Never merge them.
6. **No HDFS.** Single machine: Parquet on a local volume. Spark reads by URI, so production would
   only change the path. This is a deliberate, documented choice.
7. **`config/schema.yml` is the data contract.** It was validated against the real CSV header
   (`diff` on the header vs the `source:` fields → identical). Do not edit it without re-validating.
8. **The rule engine is never duplicated.** The streaming consumer calls `rules.engine.evaluate_batch`
   inside `foreachBatch`, with the same arguments as the batch pipeline — a micro-batch *is* an
   ordinary static DataFrame. A test asserts it is the engine's own function and not a copy. A second
   implementation of the rules would destroy the only thing the PoC proves.
9. **The notifier's dry run is the default**, and each transport is an interchangeable
   `send(subject, body, payload) -> bool`. The notification logic must not know how the message
   travels. Dedup key: `(incident_id, batch_id, transport)`. A delivery failure exits 0 and is
   retried; a missing input file exits 1.
10. **The Kafka connector is installed into `$SPARK_HOME/jars` at image build time.** Never
    `--packages` at runtime: this project already hit `basedir must be absolute: ?/.ivy2` once, and a
    test asserts Ivy never runs, in a container with no network.
11. **`frontend/index.html` is generated and deterministic.** Never hand-edit it. No timestamp, no
    absolute path, no random id, sorted JSON — `make verify` regenerates it and compares byte for
    byte, so a stale page is a failing check. Run `make frontend` after anything that changes an
    export or a result.

## Layout

```
config/     settings.yml (paths, Spark resources), schema.yml (data contract), rules.yml (part 2)
src/common/     config, Spark session factory, schema contract, timing helpers
src/pipeline/   ingestion (CSV→Parquet) and the micro-batch loop
src/profiling/  part 1
src/rules/      part 2 — declarative engine, Spark and DuckDB backends
src/anomaly/    part 3 — detectors, alerts, incidents, notification transports
src/injection/  fault & drift injection (ground truth for the experiments)
src/export/     tables consumed by Power BI
src/streaming/  Kafka proof of concept: produce, consume (foreachBatch -> rules.engine), verify
scripts/        verify.py (22 checks), build_frontend.py, serve_frontend.py, install_spark_kafka.py
data/           raw/ bronze/ silver/ gold/ — NEVER committed (git-ignored)
results/        profiling, experiments, injection ground truth, notifications, streaming, tests
exports/        tables for Power BI
frontend/       generated pipeline explorer (committed; see decision 11)
docs/           French documentation, one file per part of the brief
```

## How to run

Everything runs in Docker. Never run Spark on the host.

```
make build        # build the image
make convert      # CSV -> partitioned Parquet (bronze)
make shape        # quick: rows, columns, years
make profile      # full profiling (part 1) -> results/profiling/
make rules        # part 2 — rules over the whole dataset
make pipeline     # part 4 — the 87 monthly batches, writes exports/
make inject       # part 3 — inject known faults, writes the ground truth
make detect       # part 3 — anomalies, alerts, incidents
make explain      # per-rule attribution of score variations -> score_contributions.csv
make notify       # part 3 — TRANSPORT=dryrun (default) | webhook | email
make experiments  # experiments A–D, ~1 h
make test         # unit tests
make verify       # 22 consistency checks over the produced artefacts
make frontend     # regenerate frontend/index.html from the exports
make shell        # shell in the container
```

Streaming PoC (needs Kafka; everything above does not):

```
make stream-verify / stream-produce / stream-consume / stream-down
```

The container starts as root only to create a passwd entry for the host user, then drops privileges
(`scripts/docker-entrypoint.sh`). This is required: without a passwd entry, Java and Hadoop fail with
`basedir must be absolute: ?/.ivy2` and then `Invalid UID, could not determine effective user`.

## Code conventions

- Python 3.13, `from __future__ import annotations`, type hints on public functions.
- Spark settings live **only** in `src/common/spark.py`, so experiments stay comparable.
- Paths come from `config/settings.yml` through `common.config`, never hard-coded.
- **Minimise the number of Spark jobs.** Profile columns in wide aggregations, not in a Python loop
  over 46 columns. Fold categorical columns into `(column, value)` pairs so one `groupBy` covers all
  of them. A loop that triggers one full scan per column is a bug, not a style issue. The same
  applies to rules: all 49 are evaluated in one wide aggregation per batch.
- `scripts/verify.py` and `scripts/build_frontend.py` use the **standard library only** — they must
  run outside the container.
- Secrets come from the environment (`.env`, never committed): `ALERT_WEBHOOK_URL`, `SMTP_*`,
  `ALERT_EMAIL_*`. They must never appear in logs or in produced files.
- Measure time and memory with `common.timing.measure`; those numbers feed the experiments.
- Log progress for anything that takes minutes. A silent long job is a bug.
- Comments explain *why*, not *what*.

## Testing

Every module needs tests with a **known-defect fixture**: data whose defects are counted in advance,
so assertions check exact numbers, not just absence of a crash. See `tests/test_profiling.py`
(30 missing, 8 unreadable, 3 duplicate rows, 8 outliers).

Run `make test` before every commit. Never commit with failing tests.

`make verify` is complementary and not a substitute: it re-reads what the pipeline actually produced
and checks it against itself — batch ids, score ranges, `conformity_rate` recomputation, catalogue
agreement, duplicate counts, and the freshness of the generated explorer.

## Never

- Commit anything under `data/` (2.9 GB CSV), `.env`, or Kaggle credentials.
- Edit files the user uploaded; work on copies.
- Add a dependency without pinning it in `requirements.txt`.
- "Clean" the data in the bronze layer. Defects are the subject of study.
- Hand-edit `frontend/index.html` (decision 11).

## Status

| Part | State |
|---|---|
| Setup, Docker, CSV→Parquet | done, tested |
| 1. Profiling | done, run on the full dataset |
| 2. Quality rules | done (49 rules, Spark + DuckDB backends) |
| 3. Anomalies & drift | done (seasonal reference, 3 alerting policies, fault injector, schema drift) |
| 3b. Notification | done (`make notify`, dryrun/webhook/email, French HTML digest) |
| 4. Micro-batch pipeline | done (87 batches, 580.4 s) |
| 5. Power BI dashboard | **done** — 4 pages, `.pbix` and screenshots in `dashboard/` |
| Experiments | A, B, C, D done (`make experiments`, ~1 h); results in docs/06 |
| Verification | `make verify` — 22 checks; `make test` — 304 tests |
| Pipeline explorer | `make frontend` (generated, deterministic; `verify` fails if stale); docs/10 |
| Streaming PoC | `make stream-verify`: batch == Kafka stream on 2020-07; docs/09 |

Delivery status and the list of what was deliberately **not** built: `TODO.md`.