.PHONY: help setup test lint format docker-up docker-down init-db run-consumer seed-data clean dbt-run dbt-test api-run pre-commit-install

help:
	@echo "Energy Data Pipeline - Available Commands"
	@echo "=========================================="
	@echo "SETUP & ENVIRONMENT"
	@echo "  make setup              - Install dependencies & hooks"
	@echo "  make docker-up          - Start Docker containers"
	@echo "  make docker-down        - Stop Docker containers"
	@echo "  make init-db            - Initialize database schema"
	@echo ""
	@echo "CODE QUALITY"
	@echo "  make test               - Run tests with coverage"
	@echo "  make lint               - Check code style (Python)"
	@echo "  make format             - Auto-format code"
	@echo "  make pre-commit-install - Install pre-commit hooks"
	@echo "  make pre-commit-run     - Run pre-commit on all files"
	@echo ""
	@echo "RUNNING SERVICES"
	@echo "  make run-consumer       - Start Kafka consumer"
	@echo "  make api-run            - Start FastAPI query server"
	@echo "  make seed-data          - Generate & load test data"
	@echo ""
	@echo "dbt TRANSFORMATIONS"
	@echo "  make dbt-run            - Run dbt models"
	@echo "  make dbt-test           - Run dbt tests (data quality)"
	@echo "  make dbt-docs           - Generate dbt documentation"
	@echo ""
	@echo "UTILITIES"
	@echo "  make clean              - Clean up artifacts"
	@echo "  make quickstart         - Setup + Docker + DB + Tests"
	@echo ""

setup:
	@echo "Installing dependencies..."
	poetry install --with dev --no-root
	@if command -v pre-commit >/dev/null 2>&1; then \
		pre-commit install; \
	else \
		echo "pre-commit not found; skipping git hook installation"; \
	fi
	@echo "✓ Setup complete!"

test:
	@echo "Running tests with coverage..."
	poetry run pytest tests/ -v --cov=src --cov-report=html
	@echo "✓ Coverage report: htmlcov/index.html"

lint:
	@echo "Checking code style..."
	poetry run ruff check src/ tests/
	@echo "✓ Linting complete!"

format:
	@echo "Auto-formatting code..."
	poetry run ruff format src/ tests/
	@echo "✓ Formatting complete!"

docker-up:
	@echo "Starting Docker containers..."
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	sleep 3
	docker-compose exec -T postgres psql -U postgres -c "CREATE DATABASE energy_pipeline_test;" || true
	@echo "✓ Containers started!"
	@echo "  PostgreSQL:  localhost:5433"
	@echo "  Kafka:       localhost:9092"
	@echo "  Zookeeper:   localhost:2181"

docker-down:
	@echo "Stopping Docker containers..."
	docker-compose down
	@echo "✓ Containers stopped!"

init-db:
	@echo "Initializing database schema..."
	docker-compose exec -T postgres psql -U postgres -d energy_pipeline_db < scripts/001_initial_schema.sql
	@echo "✓ Database schema initialized!"

run-consumer:
	@echo "Starting Kafka consumer..."
	@echo "Make sure Docker containers are running: make docker-up"
	poetry run python -m src.kafka_consumer.consumer

seed-data:
	@echo "Seeding test data (10 buildings x 30 readings)..."
	poetry run python scripts/seed_test_data.py 10 30
	@echo "✓ Test data seeded!"

clean:
	@echo "Cleaning up artifacts..."
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	rm -rf .coverage htmlcov .pytest_cache .ruff_cache
	@echo "✓ Cleanup complete!"

# Quick start sequence
quickstart: setup docker-up init-db
	@echo "✓ Environment ready! Next steps:"
	@echo "  1. Run tests:     make test"
	@echo "  2. Run consumer:  make run-consumer"
	@echo "  3. Seed data:     make seed-data"
	@echo "  4. Query API:     make api-run"

pre-commit-install:
	@echo "Installing pre-commit hooks..."
	poetry run pre-commit install
	@echo "✓ Pre-commit hooks installed!"

pre-commit-run:
	@echo "Running pre-commit on all files..."
	poetry run pre-commit run --all-files

dbt-run:
	@echo "Running dbt models..."
	cd dbt_transformations && poetry run dbt run --profiles-dir ./profiles
	@echo "✓ dbt models executed!"

dbt-test:
	@echo "Running dbt data quality tests..."
	cd dbt_transformations && poetry run dbt test --profiles-dir ./profiles
	@echo "✓ dbt tests complete!"

dbt-docs:
	@echo "Generating dbt documentation..."
	cd dbt_transformations && poetry run dbt docs generate --profiles-dir ./profiles
	cd dbt_transformations && poetry run dbt docs serve --profiles-dir ./profiles
	@echo "✓ dbt docs available at http://localhost:8000"

api-run:
	@echo "Starting FastAPI query server..."
	poetry run uvicorn src.api.query_api:app --host 0.0.0.0 --port 8000 --reload
	@echo "✓ API available at http://localhost:8000"
	@echo "✓ Docs at http://localhost:8000/docs"

test-metrics:
	@echo "Testing Prometheus metrics..."
	poetry run pytest tests/ -k metrics -v

test-performance:
	@echo "Running performance tests..."
	poetry run pytest tests/ -m performance -v --profile

benchmark:
	@echo "Running performance benchmarks..."
	poetry run python scripts/benchmark.py

integration-test:
	@echo "Running full integration tests..."
	pytest tests/integration/ -v --tb=short

# Developer workflow
dev-setup: setup pre-commit-install docker-up init-db
	@echo "✓ Development environment ready!"

# CI simulation (what GitHub Actions runs)
ci-check: lint test
	@echo "✓ CI checks passed!"
