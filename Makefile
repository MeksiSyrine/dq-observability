export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)

RUN := docker compose run --rm --service-ports dq

.DEFAULT_GOAL := help
.PHONY: help build shell download convert profile test clean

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

profile: ## Read the Parquet dataset and print its basic shape (Day 1 smoke test)
	$(RUN) python -m profiling.run

test: ## Run the unit tests
	$(RUN) pytest -q

clean: ## Remove generated Parquet data and results (keeps raw CSV)
	rm -rf data/bronze/* results/*.json results/*.csv
