.DEFAULT_GOAL := help
SHELL := /bin/bash

UV ?= uv
COMPOSE ?= docker compose

.PHONY: help setup lint fmt test

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

## ---------------------------------------------------------------- development
setup: ## Create the virtualenv and install git hooks
	$(UV) sync
	$(UV) run pre-commit install

lint: ## Ruff + Black check
	$(UV) run ruff check .
	$(UV) run black --check .

fmt: ## Auto-format
	$(UV) run ruff check --fix .
	$(UV) run black .

test: ## Unit tests (Spark tests need Java 17)
	$(UV) run pytest
