export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)

RUN := docker compose run --rm --service-ports dq

.DEFAULT_GOAL := help
.PHONY: help build shell download convert shape profile rules rules-month pipeline inject detect notify experiments explain test clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

build: ## Build the Docker image
	docker compose build

shell: ## Open a shell in the container
	$(RUN) bash

download: ## Download the US Accidents dataset from Kaggle into data/raw
	$(RUN) bash scripts/download_data.sh

convert: ## Convert the raw CSV to partitioned Parquet (bronze layer)
	$(RUN) python -m pipeline.convert_to_parquet --overwrite

shape: ## Print the shape of the Parquet dataset (quick smoke test)
	$(RUN) python -m profiling.run --shape-only

profile: ## Run the full data profiling (part 1) into results/profiling/
	$(RUN) python -m profiling.run

rules: ## Evaluate the quality rules (part 2) on the whole dataset into results/rules/all/
	$(RUN) python -m rules.run

rules-month: ## Evaluate the quality rules on one month: make rules-month YEAR=2022 MONTH=6
	@test -n "$(YEAR)" -a -n "$(MONTH)" || { echo "Usage: make rules-month YEAR=2022 MONTH=6"; exit 1; }
	$(RUN) python -m rules.run --year $(YEAR) --month $(MONTH)

pipeline: ## Micro-batch pipeline (part 4) into exports/, resuming; extra flags via ARGS="--from 2017-01 --to 2017-12"
	$(RUN) python -m pipeline.run_batches $(ARGS)

inject: ## Fault/drift injection (part 3) from config/injection.yml into data/injected/ + results/injection/
	$(RUN) python -m injection.inject $(ARGS)

detect: ## Anomaly and drift detection (part 3): rewrites exports/anomalies.csv and alerts.csv
	$(RUN) python -m anomaly.detect $(ARGS)

TRANSPORT ?= dryrun
notify: ## Notify critical open incidents: TRANSPORT=dryrun|webhook|email (default dryrun); ARGS="--since 2022-01 --force"
	$(RUN) python -m anomaly.notify --transport $(TRANSPORT) $(ARGS)

explain: ## Attribute each batch's global_score change to rules: exports/score_contributions.csv
	$(RUN) python -m export.explain $(ARGS)

experiments: ## Experiments A, C, D, B into results/experiments/ (long: ~1 h); subset via ARGS="A D"
	$(RUN) python -m experiments.run $(ARGS)

test: ## Run the unit tests
	$(RUN) pytest -q

clean: ## Remove generated Parquet data and results (keeps raw CSV)
	rm -rf data/bronze/* results/*.json results/*.csv results/profiling results/rules

verify: ## Check the outputs are consistent and the deliverables are present
	python3 scripts/verify.py
