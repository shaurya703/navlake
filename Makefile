# Every target assumes `source env.sh` has been run, or runs through it.
SHELL := /bin/bash
VENV  := .venv/bin
RUN   := source env.sh &&
DATE  ?= $(shell date +%F)
CACHE ?= $(HOME)/Desktop/prjcts/hidden-mutual-fund-fees/data/raw/nav

.PHONY: help setup seed ingest transform load dbt test dbt-docs pipeline airflow clean tf-plan tf-apply

help:
	@grep -E '^[a-z-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "};{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

setup: ## Create the venv and install everything
	./scripts/install.sh

seed: ## Cold start: hardlink an existing payload cache into today's raw partition
	$(RUN) $(VENV)/python jobs/ingest_nav.py --ingest-date $(DATE) --from-cache $(CACHE)

ingest: ## Incremental fetch: seed from the previous partition, download the delta
	$(RUN) $(VENV)/python jobs/ingest_nav.py --ingest-date $(DATE) --seed-from-previous

transform: ## PySpark: raw JSON -> partitioned curated Parquet
	$(RUN) $(VENV)/python jobs/spark_transform.py --ingest-date $(DATE)

load: ## Register the curated Parquet as warehouse sources
	$(RUN) $(VENV)/python jobs/load_warehouse.py

dbt: ## Build and test every model
	$(RUN) cd dbt && ../$(VENV)/dbt build

dbt-docs: ## Generate and serve the model lineage graph
	$(RUN) cd dbt && ../$(VENV)/dbt docs generate && ../$(VENV)/dbt docs serve

test: ## Unit tests for the Spark transform
	$(RUN) $(VENV)/pytest tests/ -v

pipeline: transform load dbt ## Full run over an already-populated raw partition

airflow: ## Start Airflow locally (UI on :8080)
	$(RUN) $(VENV)/airflow standalone

tf-plan: ## Preview the GCP infrastructure
	cd terraform && terraform init -input=false && terraform plan

tf-apply: ## Create the GCP infrastructure
	cd terraform && terraform apply

clean: ## Drop derived data. The raw zone is never touched.
	rm -rf lake/curated lake/navlake.duckdb dbt/target dbt/logs
