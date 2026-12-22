# gha-lakehouse: developer entry points. `make help` lists targets.
# After `make up`, the Python targets run inside the dev container automatically;
# without a running container (or in CI) they run with the local uv environment.
SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE := docker compose
UV      ?= uv
TARGET  ?= dev
START   ?=
END     ?=

ifeq ($(wildcard /.dockerenv),)
EXEC := $(shell $(COMPOSE) ps -q dev 2>/dev/null | grep -q . && echo "$(COMPOSE) exec -T dev")
endif
RUN := $(EXEC) $(UV) run

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

## ---------- Docker dev environment ----------
.PHONY: up down sh
up: ## Build the dev image (Python 3.12 + Java 17 + uv) and start the dev container
	$(COMPOSE) up -d --build --wait dev
	$(COMPOSE) exec -T dev uv sync --frozen

down: ## Stop the dev container
	$(COMPOSE) down

sh: ## Shell inside the dev container
	$(COMPOSE) exec dev bash

## ---------- Quality gate ----------
.PHONY: setup lint fmt typecheck test test-unit test-integration
setup: ## Local (non-Docker) install: uv sync + pre-commit hooks
	$(UV) sync --frozen
	$(UV) run pre-commit install

lint: ## Ruff lint + format check
	$(RUN) ruff check src tests scripts
	$(RUN) ruff format --check src tests scripts

fmt: ## Auto-format Python
	$(RUN) ruff check --fix src tests scripts
	$(RUN) ruff format src tests scripts

typecheck: ## mypy strict on src/
	$(RUN) mypy

test: ## Unit + local Spark/Delta integration tests (no network)
	$(RUN) pytest -m "not live" --cov --cov-report=term --cov-report=xml --junitxml=junit.xml

test-unit: ## Unit tests only (no Spark)
	$(RUN) pytest -m unit

test-integration: ## Local Spark + Delta tests (Java 17)
	$(RUN) pytest -m integration

## ---------- Pipeline ----------
.PHONY: local-demo ingest backfill
local-demo: ## 4 real hours (5 % sample) -> bronze -> silver -> gold with DQ gates, local lake
	$(RUN) gha ingest range --start 2026-01-14-14 --end 2026-01-14-18 --sample-pct 5 --target local
	$(RUN) gha local pipeline --reference 2026-01-14T18:00:00

ingest: ## Ingest the last 3 completed hours to GHA_LANDING (local dir or the Volume)
	$(RUN) gha ingest recent --n 3

backfill: ## Ingest START=YYYY-MM-DD END=YYYY-MM-DD (end exclusive) to GHA_LANDING; resumable
	@test -n "$(START)" -a -n "$(END)" || (echo "usage: make backfill START=YYYY-MM-DD END=YYYY-MM-DD"; exit 1)
	$(RUN) gha ingest range --start $(START) --end $(END)

## ---------- Databricks ----------
.PHONY: bundle-validate bundle-check catalog deploy-dev deploy-prod run-daily-dev run-backfill probe
TARGET ?= dev
bundle-validate: ## databricks bundle validate -t $(TARGET) (needs DATABRICKS_HOST/TOKEN)
	$(EXEC) databricks bundle validate -t $(TARGET)

bundle-check: ## Offline: bundle YAML vs `databricks bundle schema` + DAG vs code (no workspace)
	$(RUN) pytest tests/unit/test_bundle.py -q

catalog: ## Create the catalog of TARGET (gha_$(TARGET)) if missing
	$(RUN) gha ensure-catalog --name gha_$(TARGET)

deploy-dev: catalog ## Deploy the bundle to dev
	$(EXEC) databricks bundle deploy -t dev

deploy-prod: ## Deploy the bundle to prod (normally GitHub Actions with approval)
	$(MAKE) catalog TARGET=prod
	$(EXEC) databricks bundle deploy -t prod

run-daily-dev: ## Run gha_daily in dev and wait
	$(EXEC) databricks bundle run gha_daily -t dev

run-backfill: ## Run gha_backfill in dev for START= END= (YYYY-MM-DD, end exclusive)
	@test -n "$(START)" -a -n "$(END)" || (echo "usage: make run-backfill START=2025-12-01 END=2025-12-08" && exit 1)
	$(EXEC) databricks bundle run gha_backfill -t dev --params start=$(START),end=$(END)

probe: ## Import and run the direct-download probe notebook on serverless (Phase 1)
	$(RUN) gha probe

## ---------- Docs ----------
.PHONY: docs changelog
docs: ## List docs and ADRs
	@ls docs docs/adr

changelog: ## Regenerate CHANGELOG.md from conventional commits
	$(RUN) git-cliff -o CHANGELOG.md

## ---------- Phase 8: benchmark and drills ----------
.PHONY: benchmark benchmark-local drills
benchmark: ## Layout benchmark on the SQL warehouse: WAREHOUSE_ID= DATASET= [FILE_MB=]
	@test -n "$(WAREHOUSE_ID)" -a -n "$(DATASET)" || (echo "usage: make benchmark WAREHOUSE_ID=... DATASET='2026-01-13..14 100%'" && exit 1)
	$(RUN) gha benchmark --warehouse-id $(WAREHOUSE_ID) --catalog gha_$(TARGET) --dataset "$(DATASET)" $(if $(FILE_MB),--target-file-mb $(FILE_MB),)

benchmark-local: ## Layout benchmark on the local bench lake (data/bench/lake) [FILE_MB=]
	$(RUN) gha local benchmark --lake data/bench/lake --dataset "$(or $(DATASET),local)" $(if $(FILE_MB),--target-file-mb $(FILE_MB),)

drills: ## Phase 8 failure drills on a throwaway local lake (data/drill), output for the runbook
	for d in setup missing-hour bad-deploy resume accidental-delete schema-drift; do \
	  $(RUN) python scripts/failure_drill.py $$d || exit 1; done

## ---------- Phase 9: dashboard and site ----------
.PHONY: dashboard export-local site-test
dashboard: ## Regenerate the AI/BI dashboard JSON from sql/dashboard/*.sql
	$(RUN) gha build-dashboard

export-local: ## Gold of a local lake -> site/public/data [LAKE=data/lake]
	$(RUN) gha local export-static --lake $(or $(LAKE),data/lake)

site-test: ## Build the site and run its Playwright tests (Node 22.12+)
	cd site && npm ci && npm run build && npx playwright install chromium && npm run test:e2e
