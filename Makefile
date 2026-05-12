# rhizome - local CI shortcuts. Targets mirror the GitHub Actions
# pipeline so the same gates can be exercised from a developer machine.

SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

COMPOSE := docker compose -f deploy/docker-compose.yml
GRADLE  := cd control-plane && ./gradlew
CARGO   := cargo

.PHONY: help
help:
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

.PHONY: fmt
fmt: ## Check formatting (does not fix).
	$(CARGO) fmt --all -- --check

.PHONY: fmt-fix
fmt-fix: ## Apply formatting.
	$(CARGO) fmt --all

.PHONY: lint
lint: ## Rust clippy + Kotlin detekt.
	$(CARGO) clippy --workspace --all-targets -- -D warnings
	$(GRADLE) detekt --no-daemon

.PHONY: test
test: ## Unit + integration tests (no docker).
	$(CARGO) test --workspace --all-targets
	$(GRADLE) test --no-daemon

.PHONY: cov
cov: ## Coverage gates (Rust tarpaulin >= 70%, Kotlin kover >= 60%).
	$(CARGO) tarpaulin --fail-under 70
	$(GRADLE) koverXmlReport koverVerify --no-daemon

.PHONY: docs
docs: ## cargo doc (-D warnings) + dokkaHtml.
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --workspace --no-deps --all-features
	$(GRADLE) dokkaHtml --no-daemon

.PHONY: up
up: ## Bring the full docker compose stack up.
	$(COMPOSE) up -d --build --wait

.PHONY: down
down: ## Tear the stack down and remove volumes.
	$(COMPOSE) down -v

.PHONY: e2e
e2e: up ## Smoke E2E: CRUD + auth.
	RHIZOME_E2E_EXTERNAL=1 RHIZOME_E2E_SKIP_BUILD=1 \
	    pytest -q tests/e2e/test_crud.py tests/e2e/test_auth.py

.PHONY: e2e-full
e2e-full: up ## Full E2E suite (~3 minutes).
	RHIZOME_E2E_EXTERNAL=1 RHIZOME_E2E_SKIP_BUILD=1 \
	    pytest -q tests/e2e/

.PHONY: bench
bench: ## Criterion micro-benchmarks.
	$(CARGO) bench -p pathfinder-pete

.PHONY: ci-local
ci-local: fmt lint test cov docs e2e ## Run the full CI pipeline locally.

.PHONY: clean
clean: ## cargo clean + gradle clean + docker volume prune.
	$(CARGO) clean
	$(GRADLE) clean --no-daemon
	$(COMPOSE) down -v || true
