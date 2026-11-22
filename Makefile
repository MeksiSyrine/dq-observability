export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)

RUN := docker compose run --rm --service-ports dq

.DEFAULT_GOAL := help
.PHONY: help build shell download convert shape profile rules rules-month test clean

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

test: ## Run the unit tests
	$(RUN) pytest -q

clean: ## Remove generated Parquet data and results (keeps raw CSV)
	rm -rf data/bronze/* results/*.json results/*.csv results/profiling results/rules
