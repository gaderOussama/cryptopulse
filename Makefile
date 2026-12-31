# =============================================================================
# CryptoPulse — Makefile
# =============================================================================
# Shortcuts for common operations. Run `make help` for usage.
# =============================================================================

.PHONY: help up down restart logs build test seed init clean lint

# Default target
help: ## Show this help message
	@echo "CryptoPulse — Available commands:"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'
	@echo ""

# --- Docker Compose ---

up: ## Start all services (docker compose up -d --build)
	docker compose up -d --build

down: ## Stop all services and remove containers
	docker compose down

down-v: ## Stop all services, remove containers AND volumes (destructive)
	docker compose down -v

restart: down up ## Restart all services

build: ## Build all Docker images without starting
	docker compose build

logs: ## Follow logs for all services
	docker compose logs -f

logs-streaming: ## Follow streaming service logs
	docker compose logs -f streaming

logs-airflow: ## Follow Airflow scheduler logs
	docker compose logs -f airflow-scheduler

# --- Initialization ---

init: ## Initialize PostgreSQL schema + MinIO buckets
	docker compose run --rm init-postgres
	docker compose run --rm init-minio

seed: ## Seed historical data (7 days backfill)
	docker compose exec streaming env PYTHONPATH=/app python scripts/seed_historical_data.py

# --- Testing ---

test: ## Run all Python unit tests
	python -m pytest tests/ -v --tb=short

test-cov: ## Run tests with coverage report
	python -m pytest tests/ -v --tb=short --cov=ingestion --cov=streaming --cov=storage --cov-report=term-missing

test-dbt: ## Run dbt tests
	cd dbt_cryptopulse && dbt test

# --- Development ---

lint: ## Run code quality checks
	python -m py_compile storage/schemas.py
	python -m py_compile storage/postgres_client.py
	python -m py_compile storage/minio_client.py

clean: ## Remove Python cache files
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	find . -type f -name "*.pyo" -delete 2>/dev/null || true

# --- Status ---

status: ## Show Docker Compose service status
	docker compose ps

health: ## Check health of all services
	@echo "--- Service Health ---"
	@docker compose ps --format "table {{.Name}}\t{{.Status}}"
