export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)

RUN := docker compose run --rm --service-ports dq

# Streaming PoC (docs/09): the Kafka file is merged with the main one, so the broker and the dq
# container share the project network. The main targets above never load it.
KAFKA := docker compose -f docker-compose.yml -f docker-compose.kafka.yml
KRUN := $(KAFKA) run --rm dq
# While Kafka runs, plain `docker compose run` (main file only) would warn about "orphan"
# containers of the same project on every target. They are not orphans: silence the warning.
export COMPOSE_IGNORE_ORPHANS := 1

.DEFAULT_GOAL := help
.PHONY: help build shell download convert shape profile rules rules-month pipeline inject detect notify experiments explain test clean \
	stream-up stream-produce stream-consume stream-verify stream-down frontend frontend-serve

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-15s %s\n", $$1, $$2}'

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

stream-up: ## Start Kafka (KRaft, one broker) and create the topic accidents.raw
	$(KAFKA) up -d kafka kafka-init
	$(KAFKA) wait kafka-init

stream-produce: ## Publish a bronze month to accidents.raw; ARGS="--batch 2020-07 --rate 500 --limit 5000"
	$(KRUN) python -m streaming.produce $(ARGS)

stream-consume: ## Score accidents.raw micro-batch by micro-batch; ARGS="--max-batches 5"
	$(KRUN) python -m streaming.consume $(ARGS)

stream-verify: stream-up ## THE PROOF: batch vs Kafka stream on 2020-07, same score; exits 1 on any mismatch
	$(KRUN) python -m streaming.verify $(ARGS)

stream-down: ## Remove the Kafka containers (topic included) and the streaming checkpoints
	$(KAFKA) rm --stop --force --volumes kafka kafka-init
	rm -rf results/streaming/_checkpoint

test: ## Run the unit tests (JUnit report in results/tests/, read by the pipeline explorer)
	$(RUN) pytest -q --junitxml=results/tests/junit.xml

clean: ## Remove generated Parquet data and results (keeps raw CSV)
	rm -rf data/bronze/* results/*.json results/*.csv results/profiling results/rules

verify: ## Check the outputs are consistent and the deliverables are present
	python3 scripts/verify.py

# Pipeline explorer (docs/10): a static page generated from the exports. Standard library only,
# run on the host like verify — no container, no network.
frontend: ## Generate frontend/index.html from exports/ and results/ (open it with file://)
	python3 scripts/build_frontend.py

frontend-serve: frontend ## Serve the explorer on 127.0.0.1:8080 with 4 whitelisted commands; ARGS="--port 8081"
	python3 scripts/serve_frontend.py $(ARGS)
