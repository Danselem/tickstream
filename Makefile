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

# Host commands that touch AWS or dbt connection vars source .env first (Docker
# services get it via env_file). The command runs as a child of bash, so values
# containing commas (TABLES=a,b, SYMBOLS=X,Y) stay one argument; the old
# `$(call)` form split them at the comma.
WITH_ENV = bash -c 'set -a; [ -f .env ] && source .env; set +a; exec "$$@"' --

# dbt packages are a file target: a normal build skips the package hub unless
# packages.yml changed. `make dbt-deps` forces a refresh.
DBT_PACKAGES := dbt/dbt_packages
DBT_DEPS := $(UV) dbt deps --project-dir dbt --profiles-dir dbt
DBT_BUILD := $(UV) dbt build --project-dir dbt --profiles-dir dbt

.PHONY: help install up down logs restart lint format format-check typecheck test test-integration check require-env quality dbt-deps dbt-build dbt-build-unsafe dbt-refresh backfill maintenance compact dedup-bronze integrity health evidence ab-arm ab-snapshot ab-diff superset infra-bootstrap infra-plan infra-apply

help: ## Show targets
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS=":.*?## "} {printf "  %-16s %s\n", $$1, $$2}'

install: ## Install Python deps with uv (writes uv.lock)
	uv sync

require-env:
	@test -f .env || { echo "ERROR: .env is missing. Copy .env.example to .env and fill it in."; exit 1; }

up: require-env ## Start all local services (Phase 1+)
	docker compose up -d --build --scale consumer=3

down: ## Stop all local services
	docker compose down

logs: ## Tail all service logs
	docker compose logs -f

restart: require-env ## Rebuild and restart all services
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

test-integration: ## Kafka producer→consumer roundtrip (needs localhost:9092)
	RUN_KAFKA_TESTS=1 $(UV) pytest -m integration

check: lint format-check typecheck test ## Lint, format check, types, offline tests

quality: require-env ## Run Great Expectations once (needs .env)
	$(WITH_ENV) $(UV) python -m pipeline.scheduler --once --quality-only

# dbt reads connection details from env (profiles.yml uses env_var), so .env is
# sourced first. Gated on GX by default: a failed quality run stops the build.
dbt-deps: require-env ## Install/refresh dbt packages (dbt_utils)
	$(WITH_ENV) $(DBT_DEPS)

$(DBT_PACKAGES): dbt/packages.yml
	$(WITH_ENV) $(DBT_DEPS)

dbt-build: require-env $(DBT_PACKAGES) quality ## Deps if needed, GX gate, then dbt build
	$(WITH_ENV) $(DBT_BUILD)

dbt-build-unsafe: require-env $(DBT_PACKAGES) ## dbt build without GX (backfill/recovery only)
	$(WITH_ENV) $(DBT_BUILD)

# Full refresh after a history backfill: GX only covers the recent window, so the
# gate would pass regardless. Use deliberately, like dbt-build-unsafe.
dbt-refresh: require-env $(DBT_PACKAGES) ## Full-refresh dbt build without GX
	$(WITH_ENV) $(DBT_BUILD) --full-refresh

START ?=
END ?=
SYMBOLS ?=
FORCE ?=
backfill: require-env ## Backfill 1m klines (START=YYYY-MM-DD END=YYYY-MM-DD SYMBOLS= FORCE=1)
	$(WITH_ENV) $(UV) python -m pipeline.backfill $(if $(START),--start $(START),) $(if $(END),--end $(END),) $(if $(SYMBOLS),--symbols $(SYMBOLS),) $(if $(FORCE),--force,)

# --quality-only skips dbt (this target only maintains); --maintenance runs after
# a passing quality check. The scheduler loop itself calls run_once() with dbt.
maintenance: require-env ## GX + integrity, then OPTIMIZE/VACUUM on all maintained tables
	$(WITH_ENV) $(UV) python -m pipeline.scheduler --once --quality-only --maintenance

TABLES ?= bronze_trades
compact: require-env ## Compact the TABLES list via Athena (default bronze_trades; bypasses GX)
	$(WITH_ENV) $(UV) python -m pipeline.scheduler --once --maintenance-only --tables $(TABLES)

DAYS ?=
KEY ?=
dedup-bronze: require-env ## Dedup (stop consumers first; DAYS=3 scopes, KEY=SYM:ID targets one key)
	$(WITH_ENV) $(UV) python -m pipeline.scheduler --dedup-bronze $(if $(DAYS),--dedup-days $(DAYS),) $(if $(KEY),--dedup-key $(KEY),)

integrity: require-env ## Whole-table bronze duplicate check (ADR-016)
	$(WITH_ENV) $(UV) python -m pipeline.scheduler --integrity-only

health: require-env ## Collect per-layer row counts + per-symbol freshness (ADR-021)
	$(WITH_ENV) $(UV) python -m pipeline.scheduler --health-only

HOURS ?= 24
FORMAT ?= markdown
evidence: require-env ## Read-only snapshot: S3 objects, freshness, lag, quality, dbt
	$(WITH_ENV) $(UV) python -m pipeline.evidence --hours $(HOURS) --format $(FORMAT)

ARM ?= B
ab-arm: require-env ## Switch the A/B batch arm (ARM=A|B) and restart the writers
	$(WITH_ENV) $(UV) python -m pipeline.ab_arm --arm $(ARM)

PHASE ?= start
ab-snapshot: require-env ## Write a clean JSON snapshot (ARM=B PHASE=start)
	@$(WITH_ENV) $(UV) python -m pipeline.evidence --hours $(HOURS) --format json > docs/evidence/arm-$(ARM)-$(PHASE).json
	@echo "wrote docs/evidence/arm-$(ARM)-$(PHASE).json"

ab-diff: ## Diff two evidence JSON snapshots (START=... END=...)
	$(UV) python -m pipeline.ab_arm --diff $(START) $(END)

superset: require-env ## Re-run dashboard provisioning against the running Superset (Phase 3+)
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
