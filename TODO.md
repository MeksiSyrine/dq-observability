# TODO — Big Data Observability Platform (US Accidents 2016–2023)

**Mode:** individual · **Deadline:** Wed 25 Nov · **Target: finish Sun 22 Nov** · Updated 13:30 — parts 1–4 done, docs 00–04 and 07 written
**Environment:** Docker + WSL2 · **Deliverable:** GitHub repo + full Markdown documentation (steps + justification of every choice)
**Languages:** code, comments, commits and README in English · project documentation (`docs/`) in French

Legend: **[MUST]** required by the brief · **[EXTRA]** planned differentiator (cheap, high value) · **[STRETCH]** only if ahead of schedule

---

## 0. Strategy

### Scope rule
- Everything **[MUST]** done by Tue 24 Nov evening. Wed 25 = finish docs and submit.
- **[EXTRA]** items are kept only while the day's **[MUST]** items are on track — see the cut line at the end of section 2.
- Each day ends with its `docs/` file written. The documentation is graded, so it is not a final chore.

### Division of work
- **Design, review, French docs** — decided and written here, then validated against real output.
- **Implementation, tests, debugging** — Claude Code, from a spec with objective acceptance criteria.
- `CLAUDE.md` carries the non-negotiable decisions into every Claude Code session.
- A part is accepted only when it has been run on **real data** and the output matches a prediction made
  beforehand. Fixture tests prove the code does what it was told; the acceptance check proves it was
  told the right thing. Both catalogue gaps found so far were found this way, not by reading code.

### Stack (to be justified in `docs/00_architecture_and_choices.md`)
| Need | Choice | Why (short) | Alternative compared |
|---|---|---|---|
| Main engine | **PySpark (local mode) in Docker** | Taught in the course, scales beyond one machine, native Parquet + window functions | — |
| Second approach (brief requires a comparison) | **DuckDB (or Polars)** | Single-node engine, often faster at ~3 GB: an honest trade-off study | Pandas as baseline on a small sample |
| Storage | **Partitioned Parquet** on a Docker volume (no HDFS) | One machine: HDFS adds overhead without benefit; Parquet gives columnar speed. Explain how HDFS would be used at real scale | CSV |
| Metrics store | Parquet/CSV tables in `exports/` | Power BI reads them directly | PostgreSQL (if time) |
| Dashboard | **Power BI Desktop (Windows host)** | Imposed by the brief | — |
| Orchestration | `Makefile` + `docker compose run` | Reproducible, minimal | Airflow (overkill for 7 days) |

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

## 2. Plan

### Done — setup and ingestion
- [x] Repo, Docker image, container runs as host user, `make test` green, pushed
- [x] CSV header validated against `config/schema.yml` → identical
- [x] `make convert`: 7 728 394 rows, 3058 MB → 796 MB (**3.84×**), 154 s, 87 partitions
- [x] `docs/00` — architecture, stack justification, image/container lifecycle, measured figures

### Done — part 1, profiling
- [x] Presence vs readability measured separately; **0 duplicates, 0 unreadable values**
- [x] Sentinels found: −89 °F / 207 °F, 0 and 58,63 inHg, 1087 mph, 140 mi
- [x] Full run 258,7 s, peak 4,9 GB; baseline saved for drift
- [x] Null-safe row hash (found in review); `docs/01` written

### Done — part 2, quality rules
- [x] `config/rules.yml`: 49 declarative rules, 5 dimensions, 8 rule types
- [x] Engine: 2 Spark jobs per batch regardless of rule count; `coverage` and `records_affected`
- [x] Catalogue gap found by acceptance check → discrimination between batches improved **422×**
- [x] Full dataset: global score 0,9858; the 548 sentinel records surface
- [x] `docs/02` written with the measured before/after

### Done — part 4, micro-batch pipeline
- [x] 87 monthly batches, chronological, resumable; 5 tables in `exports/`
- [x] 580,4 s total; fixed cost **3,46 s per batch** = 57 % of a median batch
- [x] `docs/04` written, including the rejected single-pass alternative (7× faster)

### Done — part 3, anomalies, drift and injection
- [x] 5 detectors, 3 reference types, 16 704 evaluations
- [x] Seasonal reference: temperature PSI 1,0 → **0,048**, flagged share 90 % → 21 %
- [x] Injector: 8 fault types, seeded, long-format ground truth; contamination trap found and fixed
- [x] Alert dedup, hysteresis, incident grouping — `INC-2020-07` links 3 detectors to one cause
- [x] `docs/03` written
- [x] Alerting policies + categorical seasonal reference: **487 → 156 alerts** in 46 incidents
      (volume 6, score_drop 2, completeness 64, distribution 60, categorical 24); two runs
      byte-identical; the two pinned z-scores unchanged
- [x] `docs/03` §9 updated with the totals and a per-policy table

### In progress — experiments (Claude Code)
- [ ] **[MUST]** Experiment A — re-running. First attempt crashed at 100 % (OOM from two parallel
      runs). **Session-to-session variance measured at 1,47×** on identical work, constant across
      data sizes → CPU state, not caching or contention. Report **ratios, not absolute seconds**,
      with the within-run spread as error bars.
- [ ] **[MUST]** Experiment C — `local[1]` / `[2]` / `[4]` / `[8]` (running, ~30–40 min)
- [ ] **[MUST]** Experiment D — precision/recall/F1 per rule **by row-level join**, plus a
      threshold sweep producing precision/recall curves
- [ ] **[EXTRA]** Score decomposition → `exports/score_contributions.csv`
- [ ] **[EXTRA]** Schema drift + one injected schema fault
- [ ] **[STRETCH]** Experiment B — Spark vs DuckDB on the same catalogue

### Remaining — today
- [x] `docs/07` — conclusion, limits, Great Expectations comparison, scale-up path
- [x] `make verify` — end-to-end consistency check of the outputs and deliverables
- [ ] **[MUST]** Run `make verify` and fix anything it reports **before** starting Power BI
- [ ] **[MUST]** Power BI dashboard — follow `dashboard/GUIDE.md`. **Only non-delegable task.**
      Sections 2.2 and 2.4 first: the decimal separator and the date column both fail silently.
- [ ] **[MUST]** `docs/05` — dashboard design, data model, the row-weighted score decision
- [ ] **[MUST]** `docs/06` — experiment protocol and results
- [ ] **[MUST]** Clean-clone test — do it early, not at midnight
- [ ] **[MUST]** Final `make verify` + spot-check the figures quoted in the docs
- [ ] **[MUST]** Confirm no data or secrets tracked; push; tag `v1.0`

### Cut line if the day runs short
Drop in this order: Experiment B → schema drift → score decomposition → Experiment C.
**Never cut:** Experiment D (the injector exists for it), the Power BI dashboard (part 5 of the
brief), or the documentation.

## 3. Stretch backlog (unlikely in 4 days — mention in `docs/07` as future work)
Ordered by value for effort:
1. [ ] **Schema drift detection** — columns added/removed/retyped between batches (cheap, 1 h)
2. [ ] **Alert delivery** — Telegram/Slack/email webhook from the `alerts` table (1–2 h)
3. [ ] **Advanced cross-field rules** — coordinates vs `State`, zipcode vs `State`, timezone vs `State`
4. [ ] **Great Expectations or Deequ comparison** — same rules, compare results and effort
5. [ ] **PostgreSQL metrics store** instead of files + Power BI connector
6. [ ] **Real streaming** — Kafka + Spark Structured Streaming instead of the batch loop

---

## 4. Decision log checklist (each must appear in the docs with a justification)
- [x] Spark as main engine; Parquet, no HDFS; bronze stored as text — `docs/00` §3.1–3.3
- [x] Docker + WSL2 over a VM; image vs container lifecycle — `docs/00` §3.7–3.8
- [x] Why the IQR outlier method is inadequate here — `docs/01` §7
- [x] Why a global z-score fails on this volume series — `docs/01` §8
- [x] Evaluation scope: only completeness looks at absence — `docs/02` §2
- [x] Score formula, weights, and the rejected record-level alternative — `docs/02` §5
- [x] How the catalogue gap was found and fixed — `docs/02` §4
- [x] Micro-batch cutting, and the rejected single grouped pass — `docs/04` §2, §5.2
- [x] Reference choice: global vs rolling vs seasonal — `docs/03` §3
- [x] Jensen-Shannon over chi-square at this sample size — `docs/03` §5
- [x] Injection design and the contamination trap — `docs/03` §8
- [ ] Experiment protocol: separate processes, discarded warm-up, ratios over absolutes — `docs/06`
- [ ] Dashboard data model and the row-weighted global score — `docs/05`
- [x] Comparison with Great Expectations — `docs/07` §5
- [x] Limits: data, methodology, measurement — `docs/07` §4

## 5. Risks & mitigations
| Risk | Mitigation |
|---|---|
| Spark out of memory in WSL | Raise WSL memory, tune `spark.driver.memory`, use Parquet, process per batch |
| Slow I/O on `/mnt/c` | Keep repo + data in the WSL filesystem |
| Power BI can't read the WSL path | Export to a folder reachable from Windows (`\\wsl$\<distro>\...`) or copy `exports/` |
| Running out of time | Follow the cut line in Section 0; docs are written as I go |
| Real data too clean to show anomalies | Confirmed: 0 duplicates, 0 unreadable values. The injector provides the ground truth, and two **real** anomalies (2020-07 volume collapse, 2017→2022 completeness drift) give the detectors genuine signal to find |
| Score too flat to be useful on the dashboard | Found and fixed on day 5: the catalogue missed the dataset's worst columns. Discrimination between batches improved 337× |
