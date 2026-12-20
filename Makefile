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
local-demo: ## bronze -> silver -> gold on 1-2 real hours with delta-spark (Phase 2-5)
	@echo "local-demo: not implemented yet (arrives with Phases 2-5)"; exit 1

ingest: ## Ingest recent hours into the landing Volume (Phase 2)
	@echo "ingest: not implemented yet (Phase 2)"; exit 1

backfill: ## Backfill START=YYYY-MM-DD END=YYYY-MM-DD (Phase 2)
	@test -n "$(START)" -a -n "$(END)" || (echo "usage: make backfill START=YYYY-MM-DD END=YYYY-MM-DD"; exit 1)
	@echo "backfill: not implemented yet (Phase 2)"; exit 1

## ---------- Databricks ----------
.PHONY: bundle-validate bundle-check catalog deploy-dev deploy-prod run-daily-dev run-backfill probe
TARGET ?= dev
bundle-validate: ## databricks bundle validate -t $(TARGET) (needs DATABRICKS_HOST/TOKEN)
	databricks bundle validate -t $(TARGET)

bundle-check: ## Offline: bundle YAML vs `databricks bundle schema` + DAG vs code (no workspace)
	$(RUN) pytest tests/unit/test_bundle.py -q

catalog: ## Create the catalog of TARGET (gha_$(TARGET)) if missing
	$(RUN) gha ensure-catalog --name gha_$(TARGET)

deploy-dev: catalog ## Deploy the bundle to dev
	databricks bundle deploy -t dev

deploy-prod: ## Deploy the bundle to prod (normally GitHub Actions with approval)
	$(MAKE) catalog TARGET=prod
	databricks bundle deploy -t prod

run-daily-dev: ## Run gha_daily in dev and wait
	databricks bundle run gha_daily -t dev

run-backfill: ## Run gha_backfill in dev for START= END= (YYYY-MM-DD, end exclusive)
	@test -n "$(START)" -a -n "$(END)" || (echo "usage: make run-backfill START=2025-12-01 END=2025-12-08" && exit 1)
	databricks bundle run gha_backfill -t dev --params start=$(START),end=$(END)

probe: ## Import and run the direct-download probe notebook on serverless (Phase 1)
	$(RUN) gha probe

## ---------- Docs ----------
.PHONY: docs changelog
docs: ## List docs and ADRs
	@ls docs docs/adr

changelog: ## Regenerate CHANGELOG.md from conventional commits
	$(RUN) git-cliff -o CHANGELOG.md
