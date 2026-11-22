export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)

RUN := docker compose run --rm --service-ports dq

.DEFAULT_GOAL := help
.PHONY: help build shell download convert shape profile test clean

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

test: ## Run the unit tests
	$(RUN) pytest -q

clean: ## Remove generated Parquet data and results (keeps raw CSV)
	rm -rf data/bronze/* results/*.json results/*.csv results/profiling
