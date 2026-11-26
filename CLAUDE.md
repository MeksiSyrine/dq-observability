# CLAUDE.md — working rules for this repository

Read this before changing anything. It records decisions that are already justified in `docs/`
and must not be silently reversed.

## What this project is

A Big Data **observability platform for data quality** over the US Accidents (2016–2023) dataset
(~7.7M rows, 46 columns, 2.9 GB CSV). It is a university project, graded on the **justification of
the technical choices** as much as on the code. Every design decision must end up written in `docs/`.

It is **not** an ETL pipeline. The deliverable is a system that measures quality, detects anomalies
and drift, raises alerts, and feeds a Power BI dashboard.

## Languages

- Code, comments, docstrings, commit messages, `README.md`: **English**
- Project documentation in `docs/`: **French**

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
   (one batch = one month ≈ 96 batches).
4. **Rows with an unreadable `start_time` are kept**, in the `__HIVE_DEFAULT_PARTITION__` partition.
   They are themselves a quality defect to be measured, never dropped.
5. **Presence and readability are different measurements.** "Missing" = null or blank.
   "Unreadable" = present but fails to cast to its expected type. Never merge them.
6. **No HDFS.** Single machine: Parquet on a local volume. Spark reads by URI, so production would
   only change the path. This is a deliberate, documented choice.
7. **`config/schema.yml` is the data contract.** It was validated against the real CSV header
   (`diff` on the header vs the `source:` fields → identical). Do not edit it without re-validating.

## Layout

```
config/     settings.yml (paths, Spark resources), schema.yml (data contract), rules.yml (part 2)
src/common/     config, Spark session factory, schema contract, timing helpers
src/pipeline/   ingestion (CSV→Parquet) and the micro-batch loop
src/profiling/  part 1
src/rules/      part 2
src/anomaly/    part 3
src/injection/  fault & drift injection (ground truth for the experiments)
src/export/     tables consumed by Power BI
src/streaming/  Kafka proof of concept: produce, consume (foreachBatch -> rules.engine), verify
data/           raw/ bronze/ silver/ gold/ — NEVER committed (git-ignored)
results/        profiling output, experiment results
exports/        tables for Power BI
docs/           French documentation, one file per part of the brief
```

## How to run

Everything runs in Docker. Never run Spark on the host.

```
make build      # build the image
make convert    # CSV -> partitioned Parquet (bronze)
make shape      # quick: rows, columns, years
make profile    # full profiling (part 1) -> results/profiling/
make test       # unit tests
make shell      # shell in the container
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
  of them. A loop that triggers one full scan per column is a bug, not a style issue.
- Measure time and memory with `common.timing.measure`; those numbers feed the experiments.
- Log progress for anything that takes minutes. A silent long job is a bug.
- Comments explain *why*, not *what*.

## Testing

Every module needs tests with a **known-defect fixture**: data whose defects are counted in advance,
so assertions check exact numbers, not just absence of a crash. See `tests/test_profiling.py`
(30 missing, 8 unreadable, 3 duplicate rows, 8 outliers).

Run `make test` before every commit. Never commit with failing tests.

## Never

- Commit anything under `data/` (2.9 GB CSV), `.env`, or Kaggle credentials.
- Edit files the user uploaded; work on copies.
- Add a dependency without pinning it in `requirements.txt`.
- "Clean" the data in the bronze layer. Defects are the subject of study.

## Status

| Part | State |
|---|---|
| Setup, Docker, CSV→Parquet | done, tested |
| 1. Profiling | done, run on the full dataset |
| 2. Quality rules | done (49 rules, Spark + DuckDB backends) |
| 3. Anomalies & drift | done (seasonal reference, 3 alerting policies, fault injector) |
| 4. Micro-batch pipeline | done |
| 5. Power BI dashboard | not started |
| Experiments | A, B, C, D done (`make experiments`, ~1 h); results in docs/06 |
| Streaming PoC | `make stream-verify`: batch == Kafka stream on 2020-07; docs/09. Kafka connector baked into the image — never `--packages` |

Day-by-day plan and cut line: `TODO.md`.