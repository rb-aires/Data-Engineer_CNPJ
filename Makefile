# CNPJ medallion pipeline - developer and operator shortcuts.
#
# Docker is the supported runtime. The local targets are for development and
# tests only; they require Python 3.15+.

SHELL := /bin/bash
COMPOSE ?= docker compose

.DEFAULT_GOAL := help

.PHONY: help init build up up-detached down clean logs psql sample verify plot test-real \
        install lint format test test-integration

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

init: ## Create .env from .env.example when missing
	@test -f .env || cp .env.example .env
	@echo "Using .env"

build: ## Build the pipeline image
	$(COMPOSE) build

up: ## Run the full stack in the foreground (Ctrl-C stops the database too)
	$(COMPOSE) up --build

up-detached: ## Run the stack in the background, then print pipeline logs
	$(COMPOSE) up --build -d
	@sleep 2
	$(COMPOSE) logs --no-log-prefix pipeline || true

down: ## Stop containers, keep volumes
	$(COMPOSE) down --remove-orphans

clean: ## Stop containers and delete all data volumes
	$(COMPOSE) down --volumes --remove-orphans

logs: ## Follow pipeline logs
	$(COMPOSE) logs -f pipeline

psql: ## Open psql inside the database container
	$(COMPOSE) exec db sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

sample: ## Generate synthetic ZIPs and run the whole pipeline locally (no download)
	$(COMPOSE) run --rm pipeline sample
	SOURCE_MODE=local FORCE_DOWNLOAD=true $(COMPOSE) run --rm pipeline run
	$(COMPOSE) run --rm pipeline verify

verify: ## Print serving-database statistics
	$(COMPOSE) run --rm pipeline verify

plot: ## Write enterprise metrics and PNG charts from the gold data into ./reports
	$(COMPOSE) run --rm --no-deps pipeline insights
	mkdir -p reports
	$(COMPOSE) run --rm --no-deps --user "$$(id -u):$$(id -g)" \
		-v "$(CURDIR)/reports:/out" --entrypoint sh pipeline \
		-c 'cp -r /data/reports/. /out/'
	@echo "Charts and metrics written to ./reports"

test-real: ## Run the pipeline against the public 2023-05 mirror
	@test -f .env.test || cp .env.test.example .env.test
	$(COMPOSE) --env-file .env.test up --build

install: ## Create .venv and install the project with dev dependencies
	python3 -m venv .venv
	.venv/bin/python -m pip install --upgrade pip
	.venv/bin/pip install -e ".[dev]"

lint: ## Check linting and formatting
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .

format: ## Apply lint fixes and formatting
	.venv/bin/ruff format .
	.venv/bin/ruff check --fix .

test: ## Run fast unit tests (no database, no network)
	.venv/bin/pytest -m "not integration"

test-integration: ## Run integration tests (requires CNPJ_TEST_DATABASE_URL)
	.venv/bin/pytest -m integration
