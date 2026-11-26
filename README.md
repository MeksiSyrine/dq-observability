# dq-observability

A Big Data **data-quality observability platform**, built on the
[US Accidents (2016–2023)](https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents) dataset —
**7,728,394 records**, 46 columns, 2.9 GB of CSV.

It profiles the data, checks it against 49 declarative quality rules across five dimensions,
replays the history as 87 monthly micro-batches, detects anomalies and drift, raises deduplicated
alerts grouped into incidents, notifies the critical ones, and feeds a Power BI monitoring
dashboard. A fault injector produces ground truth so the detectors can be measured rather than
merely demonstrated. A Kafka proof of concept feeds the **same** rule engine from a stream and
shows the score comes out identical.

## Architecture

```mermaid
flowchart LR
    A[Kaggle CSV<br/>2.9 GB] --> B[Bronze<br/>Parquet, all columns as text<br/>partitioned by year/month]
    B --> C[Micro-batch simulator<br/>87 monthly batches]
    C --> D[Rule engine<br/>49 rules, 5 dimensions]
    C --> E[Detectors<br/>volume, score, drift]
    F[Fault injector<br/>ground truth] --> C
    D --> G[batch_metrics<br/>rule_results<br/>attribute_completeness]
    E --> H[anomalies<br/>alerts<br/>incidents]
    G --> I[exports/]
    H --> I
    H --> K[Notifier<br/>dry-run · webhook · email]
    I --> J[Power BI dashboard]
    I --> L[Pipeline explorer<br/>frontend/index.html]
    B -.-> M[Kafka topic] -.-> N[same rule engine<br/>via foreachBatch]
```

Engine: **PySpark in local mode, inside Docker**, with **DuckDB** as the comparison backend.
Every technical choice is justified in [`docs/00_architecture_and_choices.md`](docs/00_architecture_and_choices.md).

## Prerequisites

- Windows with **WSL2** and **Docker**, or any Linux with Docker
- ~15 GB of free disk space
- A Kaggle account for the dataset, or the CSV downloaded manually
- **Power BI Desktop** (Windows) for the dashboard

Give WSL enough memory — Spark needs it. In `C:\Users\<you>\.wslconfig`:

```ini
[wsl2]
memory=10GB
processors=6
```

Then `wsl --shutdown` in PowerShell. Keep the repository inside the WSL filesystem (`~/dq-observability`),
**not** under `/mnt/c`: file I/O there is far slower.

## Quick start

```bash
git clone https://github.com/MeksiSyrine/dq-observability.git
cd dq-observability

cp .env.example .env      # fill in your Kaggle token (skip if the CSV is already in data/raw/)
make build                # build the Docker image (first run only)
make download             # fetch the dataset into data/raw/
make convert              # CSV -> partitioned Parquet (bronze layer)
make test                 # 292 unit tests
```

Then run the platform:

```bash
make profile              # part 1 — full profiling into results/profiling/
make rules                # part 2 — rules over the whole dataset
make pipeline             # part 4 — the 87 monthly batches, writes exports/
make inject               # part 3 — inject known faults, writes the ground truth
make detect               # part 3 — anomalies, alerts, incidents
make notify               # part 3 — critical open incidents; TRANSPORT=dryrun (default) | webhook | email
make experiments          # experiments A–D
make verify               # 22 consistency checks across every produced artefact
```

`make help` lists every target. `make rules-month YEAR=2022 MONTH=6` scores a single batch;
`make pipeline ARGS="--from 2017-01 --to 2017-12"` limits the range, and the pipeline resumes
where it stopped rather than restarting.

Streaming proof of concept (docs/09). It needs Kafka; the batch pipeline above does not:

```bash
make stream-verify        # batch vs Kafka stream on 2020-07: same rows, same score (starts Kafka)
make stream-produce       # publish a month to accidents.raw; ARGS="--rate 500 --limit 5000"
make stream-consume       # score the topic micro-batch by micro-batch; ARGS="--max-batches 5"
make stream-down          # remove Kafka and the checkpoints: the demo starts again from scratch
```

Pipeline explorer (docs/10): every step with its real artefacts, for the presentation.

```bash
make frontend             # generate frontend/index.html from the exports; open it with file://, offline
make frontend-serve       # optional: same page on http://127.0.0.1:8080 with 4 runnable commands
```

The page is generated from the exports, never written by hand, and `make verify` regenerates it into
a temporary file and compares byte for byte — so a page that no longer matches its inputs is a
failing check rather than a silent lie. Regenerate it after anything that touches an export.

## Results

| | |
|---|---|
| Records processed | **7,728,394** (Jan 2016 – Mar 2023, 87 months, no gaps) |
| CSV → Parquet | 3058 MB → 796 MB, **3.84×**, in 154 s |
| Full profiling | 258.7 s, peak 4.9 GB |
| Quality rules | **49** across 5 dimensions, 2 Spark jobs per batch |
| Global score, full dataset | **0.9858** — completeness 0.9527, validity 1.0000, uniqueness 1.0000 |
| Micro-batch pipeline | 87 batches in 580.4 s |
| Detector evaluations | 27,579 over 87 batches → **156 alerts** in 46 incidents |
| Notification | 12 critical open incidents → 1 email digest or 12 webhook POSTs, deduplicated per transport |
| Schema drift, real data | 87/87 batches match the contract (stated, not inferred from silence) |
| Rules on injected faults (row-level join) | precision = recall = 1.0 on all 11 targeted rules, 0 false positives elsewhere |
| Schema detector on injected faults | 3/3 detected (dropped, added, retyped column), 0 false alarms on 12 batches |
| Spark vs DuckDB, full dataset | 77.4 s vs **37.4 s**; same 49 rule counts, exactly |
| Spark scaling | 1.71× at 4 cores, none beyond (4 physical cores) |
| Batch vs Kafka stream, 2020-07 | 35,229 rows, 8 micro-batches, global score **0.978676652715064 on both paths** |
| Automated checks | 292 tests · 22 `make verify` consistency checks |

### What the platform found

- **Zero duplicates and zero unreadable values** in 7.7M records. Uniqueness and conformity score
  1.0 on real data — which is why the fault injector exists.
- **Physically impossible sentinel values**: −89 °F and 207 °F temperatures, 0.0 and 58.63 inHg
  pressures, a 1087 mph wind speed. 548 records in total, invisible in any single month.
- **A Source1 outage in July–August 2020**: volume collapses from 100,471 to 35,229 records as
  Source1 drops from 65,266 to 189. Three detectors converge on one incident; the per-rule score
  attribution (`make explain`) named the cause — 91% of the score drop is end coordinates, which
  only Source1 supplies.
- **The April 2019 "quality improvement" is a weather-enrichment change**: 99% of the score jump
  is `precipitation_in` and `wind_chill_f` becoming populated, in every source the same month.
- **Four distinct quality regimes**, each separated by a step change: mean score 0.9691 (2016–2019),
  0.9871, 0.9934, then 0.9981 from late 2022.
- **Completeness is wildly unstable over time**: `precipitation_in` is 90.0% missing in June 2017
  and 3.5% in June 2022.
- **A blind spot, measured**: an injected 40% volume loss in July 2022 goes undetected (z = −1.96).
  Monthly volume varies so much in 2021–2022 that the rolling z-score needs a ~70% loss to fire.
- **An alert that cannot close.** `precipitation_in` has been open for 85 consecutive batches
  against a fixed reference of 0.2851 — the mean of two incompatible regimes (93% missing early,
  6% late), describing no period the data ever occupied.
- **A persistent defect erodes its own detectability.** On `end_lat`, the observed missing rate is
  exactly 0 at two batches, yet the robust score falls from −5.46 to −3.51: the rolling window
  absorbs the anomaly it is used to judge.
- **Rule scope decides transport-independence.** The streaming verification proves 47 of 49 rules
  are indifferent to the transport, and proves the remaining two cannot be: a duplicate whose
  copies land in different micro-batches is invisible to a rule whose window is the micro-batch.

The full analysis is in the documentation below.

## Project structure

```
config/     settings.yml · schema.yml (data contract) · rules.yml (rule catalogue) · injection.yml
src/
  common/     config, Spark session, schema contract, timing
  pipeline/   ingestion (CSV→Parquet) and the micro-batch loop
  profiling/  part 1
  rules/      part 2 — declarative rule engine
  anomaly/    part 3 — detectors, alerts, incidents, notification transports
  injection/  fault and drift injection (ground truth)
  export/     tables consumed by Power BI
  streaming/  proof of concept — the same rule engine fed by Kafka (docs/09)
scripts/    verify.py (22 checks) · build_frontend.py · serve_frontend.py · install_spark_kafka.py
tests/      unit tests, each with a known-defect fixture
docs/       French documentation, one file per part of the brief
frontend/   generated pipeline explorer (docs/10)
exports/    tables for the dashboard (git-ignored)
results/    profiling, rule results, injection ground truth, experiments, notifications
dashboard/  Power BI file, screenshots, and the build guide
data/       raw and Parquet data (git-ignored)
```

## Documentation

| File | Content |
|---|---|
| [`docs/00_architecture_and_choices.md`](docs/00_architecture_and_choices.md) | Architecture, stack justification, image/container lifecycle |
| [`docs/01_profiling.md`](docs/01_profiling.md) | Part 1 — profiling, and why the IQR method fails on this dataset |
| [`docs/02_quality_rules.md`](docs/02_quality_rules.md) | Part 2 — rule catalogue, score formula, and how a catalogue gap was found |
| [`docs/03_anomaly_and_drift.md`](docs/03_anomaly_and_drift.md) | Part 3 — detectors, the reference-choice problem, fault injection, notification |
| [`docs/04_big_data_processing.md`](docs/04_big_data_processing.md) | Part 4 — micro-batching and its measured cost |
| [`docs/05_dashboard.md`](docs/05_dashboard.md) | Part 5 — dashboard design |
| [`docs/06_experiments.md`](docs/06_experiments.md) | Experiments and evaluation |
| [`docs/07_conclusion_and_limits.md`](docs/07_conclusion_and_limits.md) | Conclusion, limits, production path |
| [`docs/08_script_de_soutenance.md`](docs/08_script_de_soutenance.md) | Presentation script and anticipated questions |
| [`docs/09_streaming_poc.md`](docs/09_streaming_poc.md) | Kafka proof of concept and what the verification proves |
| [`docs/10_pipeline_explorer.md`](docs/10_pipeline_explorer.md) | The generated explorer: design, determinism, execution mode |
| [`dashboard/GUIDE.md`](dashboard/GUIDE.md) | Step-by-step Power BI build guide |
| [`CLAUDE.md`](CLAUDE.md) | Working rules and non-negotiable design decisions |


## Testing and verification

```bash
make test      # 292 unit tests
make verify    # 22 consistency checks across the produced artefacts
```

Every module is tested against a **known-defect fixture** — data whose defects are counted in
advance, so assertions check exact numbers rather than the absence of a crash. Two real catalogue
gaps were found this way, neither of which would have surfaced by reading the code.

`make verify` is separate and complementary: it re-reads what the pipeline actually produced and
checks it against itself — 87 unique chronological batch ids summing to 7,728,394, every score in
[0,1], `conformity_rate` recomputing as `1 − failed/evaluated` on every row, the rule catalogue
matching the output, profiling and the rule engine agreeing on duplicate counts, and the generated
explorer matching a fresh build byte for byte.