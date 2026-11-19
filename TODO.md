# TODO — Big Data Observability Platform (US Accidents 2016–2023)

**Mode:** individual · **Deadline:** Wed 25 Nov 2026 (assumed: 7 days from 18 Nov) · **Budget:** ~4–6 h/day
**Environment:** Docker + WSL2 · **Deliverable:** GitHub repo + full Markdown documentation (steps + justification of every choice)
**Languages:** code, comments, commits and README in English · project documentation (`docs/`) in French

Legend: **[MUST]** required by the brief · **[EXTRA]** planned differentiator (cheap, high value) · **[STRETCH]** only if ahead of schedule

---

## 0. Strategy

### Stack (to be justified in `docs/00_architecture_and_choices.md`)
| Need | Choice | Why (short) | Alternative compared |
|---|---|---|---|
| Main engine | **PySpark (local mode) in Docker** | Taught in the course, scales beyond one machine, native Parquet + window functions | — |
| Second approach (brief requires a comparison) | **DuckDB (or Polars)** | Single-node engine, often faster at ~3 GB: an honest trade-off study | Pandas as baseline on a small sample |
| Storage | **Partitioned Parquet** on a Docker volume (no HDFS) | One machine: HDFS adds overhead without benefit; Parquet gives columnar speed. Explain how HDFS would be used at real scale | CSV |
| Metrics store | Parquet/CSV tables in `exports/` | Power BI reads them directly | PostgreSQL (if time) |
| Dashboard | **Power BI Desktop (Windows host)** | Imposed by the brief | — |
| Orchestration | `Makefile` + `docker compose run` | Reproducible, minimal | Airflow (overkill for 7 days) |

### Scope rule
- Everything **[MUST]** + **[EXTRA]** must be done by end of **Day 6 (Mon 23 Nov)**.
- Day 7 = documentation, clean-clone test, polish. **Wed 25 = buffer only.**
- **[STRETCH]** items start only if Day 6 ends with everything else done.
- **Cut line if behind** (drop in this order): Isolation Forest comparison → quarantine table → YAML rules → Source/State drill-down.

### Working rule for documentation
Write the doc **while** working, not at the end. After each phase, add to its `docs/` file: *what I did → why this choice → alternatives rejected → result*.

---

## 1. Repo structure

```
dq-observability/
├── README.md                  # overview, how to run, results summary
├── TODO.md
├── Dockerfile                 # python + JDK + pyspark + duckdb + libs
├── docker-compose.yml
├── Makefile                   # make build / download / convert / profile / test ...
├── requirements.txt
├── .env.example               # Kaggle credentials template (.env is git-ignored)
├── config/
│   ├── settings.yml           # paths, Spark resources
│   ├── schema.yml             # expected schema (data contract) + clean column names
│   └── rules.yml              # [EXTRA] declarative rules (Day 3)
├── scripts/                   # download_data.sh
├── data/                      # raw + parquet (NOT committed)
├── src/
│   ├── common/                # config, Spark session, schema contract, timing
│   ├── profiling/
│   ├── rules/
│   ├── anomaly/
│   ├── pipeline/
│   ├── injection/             # fault & drift injector
│   └── export/
├── tests/
├── exports/                   # tables consumed by Power BI
├── dashboard/                 # .pbix + screenshots
├── results/                   # experiment outputs (csv + figures)
└── docs/                      # French documentation, one file per part
    ├── 00_architecture_and_choices.md
    ├── 01_profiling.md
    ├── 02_quality_rules.md
    ├── 03_anomaly_and_drift.md
    ├── 04_big_data_processing.md
    ├── 05_dashboard.md
    ├── 06_experiments.md
    └── 07_conclusion_and_limits.md
```

---

## 2. Day-by-day plan

### Day 1 — Wed 18 Nov (afternoon/evening) · Setup
- [x] **[MUST]** Create GitHub repo + folder structure + `.gitignore` (never commit the ~3 GB data)
- [ ] **[MUST]** Configure WSL2 memory (`.wslconfig`, ≥ 8 GB if the machine allows) — snippet in the README; keep the repo in the WSL filesystem, not `/mnt/c`
- [x] **[MUST]** Write `Dockerfile` + `docker-compose.yml` (PySpark + DuckDB + pandas/matplotlib/scikit-learn)
- [ ] **[MUST]** Run `make build` and check the image builds on your machine
- [x] **[MUST]** `scripts/download_data.sh` for reproducibility (Kaggle API, or manual download into `data/raw/`)
- [ ] **[MUST]** Run `make download` to get the dataset
- [x] **[MUST]** `pipeline/convert_to_parquet.py`: CSV → Parquet partitioned by year/month, writes `results/conversion_stats.json` (tested on synthetic data)
- [ ] **[MUST]** Run `make convert` on the full dataset; copy the numbers into `docs/00` section 4 (**first experiment data point**)
- [x] **[MUST]** Start `docs/00_architecture_and_choices.md` (stack table, architecture diagram, decisions)
- [ ] **[MUST]** Check `config/schema.yml` against the real CSV header (see `contract_columns_missing` / `columns_not_in_contract` in the stats file)
- **Done when:** `make profile` can read the Parquet inside the container.

### Day 2 — Thu 19 Nov · Part 1 Profiling
- [ ] **[MUST]** Row/column counts, schema and data types
- [ ] **[MUST]** Missing rate per attribute; duplicate detection (on `ID` and on full-row)
- [ ] **[MUST]** Numeric distributions (describe + quantiles via `approxQuantile`) and categorical distributions (top-N, cardinality)
- [ ] **[MUST]** Outlier identification (IQR/MAD) on numeric columns (temperature, humidity, visibility, wind speed, pressure, distance…)
- [ ] **[MUST]** Save profiling output as a **baseline** table (reference for drift detection later)
- [ ] **[EXTRA]** Profile **by `Source` and by `State`** (does quality differ by origin?)
- [ ] **[MUST]** Write `docs/01_profiling.md` with key findings and charts
- [ ] **[MUST]** Draft the list of quality rules (name, dimension, column(s), condition, severity) — see Day 3
- **Done when:** baseline table exists, doc 01 written, rule list drafted.

### Day 3 — Fri 20 Nov · Part 2 Quality rules
Cover the 5 dimensions; **each rule returns: `rule_id, dimension, failed_count, total_count, conformity_rate, severity`.**
- [ ] **[MUST]** Completeness: required fields not null (`ID`, `Start_Time`, coordinates, `State`…)
- [ ] **[MUST]** Uniqueness: duplicate `ID`, duplicate full records
- [ ] **[MUST]** Validity: `Severity` ∈ {1..4}; lat/lng within US bounds; humidity 0–100; temperature/visibility/pressure plausible ranges; `State` in valid list
- [ ] **[MUST]** Consistency: `End_Time ≥ Start_Time`; `Weather_Timestamp` close to `Start_Time`; `Wind_Chill ≤ Temperature` (approx.); `Sunrise_Sunset` vs time of day
- [ ] **[MUST]** Conformity: timestamp format, numeric types, zipcode format, boolean columns really boolean
- [ ] **[EXTRA]** Declare rules in `config/rules.yml` (id, dimension, severity, weight) and load them in a generic Spark rule engine → adding a rule = adding YAML, not code
- [ ] **[MUST]** Global quality score: weighted average of the 5 dimension scores; **document and justify the weights**
- [ ] **[EXTRA]** Quarantine output: write failed records (with failed rule ids) to a separate Parquet table
- [ ] **[EXTRA]** Score and rule results per `Source` / `State` (drill-down)
- [ ] **[MUST]** Write `docs/02_quality_rules.md` (rule catalogue table + score formula)
- **Done when:** one command computes all rules + the global score on the full dataset.

### Day 4 — Sat 21 Nov · Part 4 Big Data processing (pipeline)
- [ ] **[MUST]** Micro-batch simulator: cut data into ordered batches by `Start_Time` (e.g. one batch per month ≈ 90 batches, or per week); document why that cut
- [ ] **[MUST]** Pipeline loop: for each batch → run rules → compute metrics → append to metrics tables
- [ ] **[MUST]** Metrics tables: `batch_metrics` (records, score, per-dimension scores, time), `rule_results`, `attribute_completeness`, plus empty `anomalies` and `alerts` tables for Day 5
- [ ] **[MUST]** Define the **export schema** for Power BI now (so the dashboard can start early)
- [ ] **[MUST]** Log execution time and memory per batch (feeds the experiments)
- [ ] **[MUST]** Write `docs/04_big_data_processing.md` (architecture, why Spark, why this batch cut, why no HDFS)
- **Done when:** `make pipeline` runs end-to-end and fills the metrics tables.

### Day 5 — Sun 22 Nov · Part 3 Anomalies + fault injection
- [ ] **[EXTRA]** Fault & drift **injector** (config-driven): inject known faults into chosen batches — nulls, duplicates, swapped lat/lng, `End_Time < Start_Time`, out-of-range values, volume drop/spike, shifted temperature distribution, a new category value. Save an **injection log** (ground truth)
- [ ] **[MUST]** Volume anomaly: seasonal robust z-score (median/MAD vs the same period history) on records per batch
- [ ] **[MUST]** Distribution drift: **PSI + KS test** (numeric), **chi-square or Jensen-Shannon** (categorical) vs the baseline
- [ ] **[MUST]** Abnormal numeric values: IQR/MAD per batch (scalable in Spark)
- [ ] **[EXTRA]** Isolation Forest on a sample as a **comparison method** (precision/recall vs IQR/MAD)
- [ ] **[MUST]** Alert logic: severity levels (info/warning/critical) from thresholds in `settings.yml`; write to `alerts` table; no duplicate alerts for the same issue
- [ ] **[MUST]** Write `docs/03_anomaly_and_drift.md` (methods, thresholds, **justification of the choice**, alternatives)
- **Done when:** injected faults show up in `anomalies`/`alerts`.

### Day 6 — Mon 23 Nov · Experiments + dashboard
- [ ] **[MUST]** Experiment A — **performance vs volume**: 10/25/50/100 % of data → time, memory, throughput
- [ ] **[MUST]** Experiment B — **two approaches**: Spark vs DuckDB (same rules, same data) → time, memory, code complexity
- [ ] **[EXTRA]** Experiment C — Spark configurations: `local[1]`, `local[2]`, `local[4]`, shuffle partitions
- [ ] **[MUST]** Experiment D — detection quality on injected faults: precision / recall / F1 for the rules and for each detector; anomaly counts and rates
- [ ] **[MUST]** Export final tables to `exports/` (CSV or Parquet)
- [ ] **[MUST]** Power BI (Windows host reading `exports/` via `\\wsl$\...` or a copied folder): records analyzed, global score, completeness per attribute, errors per category, quality over time, anomalies + alerts (use a simple star schema: batch/date, rule, attribute)
- [ ] **[MUST]** Write `docs/06_experiments.md` (tables + figures + interpretation)
- **Done when:** all experiments have a result table and the dashboard shows real data.

### Day 7 — Tue 24 Nov · Finish, document, verify
- [ ] **[MUST]** Finalize the dashboard: first page readable in 10 seconds (score, trend, active alerts); add screenshots to `dashboard/` and `docs/05_dashboard.md`
- [ ] **[MUST]** Write `docs/07_conclusion_and_limits.md` (what worked, limits, what I would do at real scale: HDFS, Kafka/Structured Streaming, orchestration)
- [ ] **[MUST]** `README.md`: overview, architecture diagram, prerequisites (Docker + WSL), exact run commands, results summary
- [ ] **[MUST]** Consistency check: every number in the docs matches the output files
- [ ] **[MUST]** **Clean-clone test**: clone the repo in a new folder, follow the README only, confirm it runs
- [ ] **[MUST]** Confirm no data or secrets are committed; tag the release (`v1.0`)

### Wed 25 Nov — Deadline / buffer
- [ ] Final push and submission. No new features.

---

## 3. Stretch backlog (only if Day 6 is complete)
Ordered by value for effort:
1. [ ] **Schema drift detection** — columns added/removed/retyped between batches (cheap, 1 h)
2. [ ] **Alert delivery** — Telegram/Slack/email webhook from the `alerts` table (1–2 h)
3. [ ] **Advanced cross-field rules** — coordinates vs `State`, zipcode vs `State`, timezone vs `State`
4. [ ] **Great Expectations or Deequ comparison** — same rules, compare results and effort
5. [ ] **PostgreSQL metrics store** instead of files + Power BI connector
6. [ ] **Real streaming** — Kafka + Spark Structured Streaming instead of the batch loop

---

## 4. Decision log checklist (each must appear in the docs with a justification)
- [ ] Why Spark as main engine, and what DuckDB/Polars shows in comparison
- [ ] Why Parquet (partitioning scheme) and why no HDFS on a single machine
- [ ] Why Docker + WSL2 instead of a VM
- [ ] How the micro-batches are cut and why
- [ ] The global score formula and weights
- [ ] Anomaly method(s) chosen, thresholds, and why over the alternatives
- [ ] How the faults were injected and why the benchmark is valid
- [ ] Dashboard data model and page design

---

## 5. Risks & mitigations
| Risk | Mitigation |
|---|---|
| Spark out of memory in WSL | Raise WSL memory, tune `spark.driver.memory`, use Parquet, process per batch |
| Slow I/O on `/mnt/c` | Keep repo + data in the WSL filesystem |
| Power BI can't read the WSL path | Export to a folder reachable from Windows (`\\wsl$\<distro>\...`) or copy `exports/` |
| Running out of time | Follow the cut line in Section 0; docs are written as I go |
| Real data too clean to show anomalies | Fault injector (Day 5) provides ground truth |
