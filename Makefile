# tickstream — the Makefile is the only entry point (see AGENTS.md).
# Phase map: install/lint/format/typecheck/test + infra-* land in Phase 0.
# up/down/logs/restart land in Phase 1. quality/dbt-build land in Phase 2.
# superset lands in Phase 3.

UV := uv run
TOFU := tofu
INFRA_DIR := infra
BOOTSTRAP_DIR := infra/bootstrap
BACKEND_CONFIG := $(INFRA_DIR)/backend.hcl

ALERT_EMAIL ?= budget-alerts@example.com

# Host commands that touch AWS or dbt connection vars source .env first
# (Docker services get it via env_file). Keep commands comma-free: $(call) splits
# arguments on commas.
WITH_ENV = bash -c 'set -a; [ -f .env ] && source .env; set +a; $(1)'

.PHONY: help install up down logs restart lint format format-check typecheck test check quality dbt-build dbt-build-unsafe dbt-refresh backfill maintenance compact dedup-bronze integrity health superset infra-bootstrap infra-plan infra-apply

help: ## Show targets
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS=":.*?## "} {printf "  %-16s %s\n", $$1, $$2}'

install: ## Install Python deps with uv (writes uv.lock)
	uv sync

up: ## Start all local services (Phase 1+)
	docker compose up -d --build --scale consumer=3

down: ## Stop all local services
	docker compose down

logs: ## Tail all service logs
	docker compose logs -f

restart: ## Rebuild and restart all services
	docker compose up -d --build --force-recreate --scale consumer=3

lint: ## Ruff lint
	$(UV) ruff check .

format: ## Ruff format (rewrites files)
	$(UV) ruff format .

format-check: ## Ruff format check (no rewrite; CI uses this)
	$(UV) ruff format --check .

typecheck: ## Mypy on src and tests
	$(UV) mypy src tests

test: ## Pytest unit suite (integration tests auto-skip without env)
	$(UV) pytest -m "not integration"

check: lint format-check typecheck test ## Everything CI runs for Python

quality: ## Run Great Expectations checks once (Phase 2+)
	$(call WITH_ENV,$(UV) python -m pipeline.scheduler --once --quality-only)

# dbt reads connection details from env (profiles.yml uses env_var), so .env is
# sourced first. `dbt deps` installs dbt_utils on first run (dbt_packages/ is gitignored).
# Gated on GX by default: a failed quality run stops the build.
dbt-build: quality ## Run dbt deps + build after GX passes (Phase 2+)
	$(call WITH_ENV,$(UV) dbt deps --project-dir dbt --profiles-dir dbt && $(UV) dbt build --project-dir dbt --profiles-dir dbt)

dbt-build-unsafe: ## dbt deps + build WITHOUT the GX gate (backfill/recovery only)
	$(call WITH_ENV,$(UV) dbt deps --project-dir dbt --profiles-dir dbt && $(UV) dbt build --project-dir dbt --profiles-dir dbt)

# Full refresh after a history backfill: GX only covers the recent window, so the
# gate would pass regardless. Use deliberately, like dbt-build-unsafe.
dbt-refresh: ## dbt deps + full-refresh build (one-off: reconcile late-arriving bronze rows)
	$(call WITH_ENV,$(UV) dbt deps --project-dir dbt --profiles-dir dbt && $(UV) dbt build --project-dir dbt --profiles-dir dbt --full-refresh)

START ?=
END ?=
SYMBOLS ?=
FORCE ?=
backfill: ## Backfill 1m klines (START=YYYY-MM-DD END=YYYY-MM-DD SYMBOLS= FORCE=1)
	$(call WITH_ENV,$(UV) python -m pipeline.backfill $(if $(START),--start $(START),) $(if $(END),--end $(END),) $(if $(SYMBOLS),--symbols $(SYMBOLS),) $(if $(FORCE),--force,))

# --quality-only skips dbt (this target only compacts); --maintenance runs after
# a passing quality check. The scheduler loop itself calls run_once() with dbt.
maintenance: ## Run Athena OPTIMIZE + VACUUM on all maintained tables (Phase 2+)
	$(call WITH_ENV,$(UV) python -m pipeline.scheduler --once --quality-only --maintenance)

TABLES ?= bronze_trades
compact: ## Compact+clean Iceberg tables via Athena OPTIMIZE/VACUUM (bypasses quality gate)
	$(call WITH_ENV,$(UV) python -m pipeline.scheduler --once --maintenance-only --tables $(TABLES))

DAYS ?=
KEY ?=
dedup-bronze: ## Dedup (stop consumers first; DAYS=3 scopes, KEY=SYM:ID targets one key)
	$(call WITH_ENV,$(UV) python -m pipeline.scheduler --dedup-bronze $(if $(DAYS),--dedup-days $(DAYS),) $(if $(KEY),--dedup-key $(KEY),))

integrity: ## Whole-table bronze duplicate check (ADR-016)
	$(call WITH_ENV,$(UV) python -m pipeline.scheduler --integrity-only)

health: ## Collect per-layer row counts + per-symbol freshness (ADR-021)
	$(call WITH_ENV,$(UV) python -m pipeline.scheduler --health-only)

superset: ## Re-run dashboard provisioning against the running Superset (Phase 3+)
	docker compose exec superset python /app/provision/provision.py

infra-bootstrap: ## One-time: create S3+DynamoDB tofu state backend, write infra/backend.hcl
	cd $(BOOTSTRAP_DIR) && $(TOFU) init && $(TOFU) apply -auto-approve
	@ACCOUNT_ID=$$(aws sts get-caller-identity --query Account --output text); \
	REGION=$${AWS_REGION:-us-east-1}; \
	printf 'bucket = "tickstream-tfstate-%s"\nkey = "tickstream/terraform.tfstate"\nregion = "%s"\ndynamodb_table = "tickstream-tfstate-lock"\nencrypt = true\n' "$$ACCOUNT_ID" "$$REGION" > $(BACKEND_CONFIG)
	@echo "Wrote $(BACKEND_CONFIG)"

infra-plan: ## Show tofu plan (needs infra/backend.hcl; run infra-bootstrap first)
	@if [ ! -f $(BACKEND_CONFIG) ]; then echo "ERROR: $(BACKEND_CONFIG) missing — run 'make infra-bootstrap' first."; exit 1; fi
	@if [ "$(ALERT_EMAIL)" = "budget-alerts@example.com" ]; then echo "WARNING: placeholder ALERT_EMAIL in use — re-run make infra-plan with ALERT_EMAIL=you@example.com; apply uses the saved plan."; fi
	cd $(INFRA_DIR) && $(TOFU) init -backend-config=backend.hcl && $(TOFU) plan -out=plan.tfplan -var="alert_email=$(ALERT_EMAIL)"

infra-apply: ## Apply the saved plan — REQUIRES EXPLICIT HUMAN APPROVAL
	cd $(INFRA_DIR) && $(TOFU) apply plan.tfplan
