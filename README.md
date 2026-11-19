# dq-observability

A Big Data **observability platform for data quality**, built on the
[US Accidents (2016–2023)](https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents) dataset (~7.7M records).

It profiles the data, checks it against quality rules (completeness, uniqueness, validity, consistency,
conformity), detects anomalies and data drift across simulated micro-batches, raises alerts and feeds a
Power BI monitoring dashboard.

> Course project (ICE5, 2026–2027), individual work. The project documentation in `docs/` is written in French;
> code, comments, commits and this README are in English.

## Architecture (target)

```mermaid
flowchart LR
    A[Kaggle CSV] --> B[Bronze layer<br/>Parquet, all columns as string]
    B --> C[Micro-batch simulator<br/>one batch per month of start_time]
    C --> D[Quality rule engine<br/>5 dimensions]
    C --> E[Anomaly and drift detection<br/>volume, PSI/KS, outliers]
    D --> F[Metric tables<br/>batch metrics, rule results, completeness]
    E --> G[Anomalies and alerts]
    F --> H[exports/]
    G --> H
    H --> I[Power BI dashboard]
```

Engine: **PySpark (local mode) in Docker**, compared with **DuckDB** in the experiments.
The reasons for each choice are in [`docs/00_architecture_and_choices.md`](docs/00_architecture_and_choices.md).

## Prerequisites

- Windows with **WSL2** and **Docker** (Docker Desktop with WSL integration, or Docker Engine inside WSL)
- `git` and `make` inside WSL
- About 15 GB of free disk space (raw CSV ~3 GB + Parquet + intermediate files)
- A Kaggle account (API token) to download the dataset, or the CSV downloaded manually
- **Power BI Desktop** on Windows for the dashboard (day 6)

### Give WSL enough memory

Spark needs memory. Run `free -h` in WSL: if the total is below ~8 GB (and your PC has more RAM), create or edit `C:\Users\<you>\.wslconfig`:

```ini
[wsl2]
memory=10GB
processors=6
swap=4GB
```

Then run `wsl --shutdown` in PowerShell and reopen WSL. Keep `SPARK_DRIVER_MEMORY` (default `6g`) below the memory given to WSL.

> Work inside the WSL filesystem (e.g. `~/dq-observability`), **not** under `/mnt/c`: file I/O there is much slower.

## Quick start

```bash
git clone https://github.com/<your-user>/dq-observability.git
cd dq-observability

cp .env.example .env        # then fill in KAGGLE_USERNAME and KAGGLE_KEY
make build                  # build the Docker image (first time only)
make download               # download the CSV into data/raw/
make convert                # CSV -> partitioned Parquet (bronze layer)
make profile                # smoke test: read the Parquet layer and print its shape
make test                   # unit tests
```

`make help` lists every target. If you prefer to download the dataset yourself, unzip it into `data/raw/`
and skip `make download`.

`make convert` writes `results/conversion_stats.json` (row count, CSV vs Parquet size, duration, peak memory).

## Project structure

```
config/        settings.yml (paths, Spark resources), schema.yml (expected schema = data contract)
scripts/       helper scripts (dataset download)
src/
  common/      configuration, Spark session, schema contract, timing helpers
  pipeline/    ingestion (CSV -> Parquet) and micro-batch processing
  profiling/   part 1: data profiling
  rules/       part 2: quality rules
  anomaly/     part 3: anomaly detection and drift
  injection/   fault and drift injection (ground truth for the experiments)
  export/      tables consumed by Power BI
tests/         unit tests
docs/          project documentation (French)
exports/       generated tables for the dashboard (git-ignored)
results/       experiment outputs
dashboard/     Power BI file and screenshots
data/          raw and Parquet data (git-ignored)
```

## Status

| Part | Status |
|---|---|
| Setup, Docker, CSV -> Parquet | ready, to run on the full dataset |
| 1. Data profiling | planned |
| 2. Data quality rules | planned |
| 4. Micro-batch pipeline | planned |
| 3. Anomaly detection and drift | planned |
| Experiments | planned |
| 5. Power BI dashboard | planned |

The day-by-day plan is in [`TODO.md`](TODO.md).

## Documentation

| File | Content |
|---|---|
| [`docs/00_architecture_and_choices.md`](docs/00_architecture_and_choices.md) | Architecture and justification of the technical choices |
| [`docs/01_profiling.md`](docs/01_profiling.md) | Part 1: data profiling |
| [`docs/02_quality_rules.md`](docs/02_quality_rules.md) | Part 2: quality rules and score |
| [`docs/03_anomaly_and_drift.md`](docs/03_anomaly_and_drift.md) | Part 3: anomaly detection and drift |
| [`docs/04_big_data_processing.md`](docs/04_big_data_processing.md) | Part 4: Big Data processing |
| [`docs/05_dashboard.md`](docs/05_dashboard.md) | Part 5: Power BI dashboard |
| [`docs/06_experiments.md`](docs/06_experiments.md) | Experiments and evaluation |
| [`docs/07_conclusion_and_limits.md`](docs/07_conclusion_and_limits.md) | Conclusion and limits |
