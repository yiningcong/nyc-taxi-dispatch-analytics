.PHONY: help setup test lint format docker-up docker-down init-db run-consumer seed-data clean

help:
	@echo "Energy Data Pipeline - Available Commands"
	@echo "=========================================="
	@echo "  make setup           - Install dependencies"
	@echo "  make test            - Run tests with coverage"
	@echo "  make lint            - Check code style"
	@echo "  make format          - Auto-format code"
	@echo "  make docker-up       - Start Docker containers"
	@echo "  make docker-down     - Stop Docker containers"
	@echo "  make init-db         - Initialize database schema"
	@echo "  make run-consumer    - Start Kafka consumer"
	@echo "  make seed-data       - Populate test data"
	@echo "  make clean           - Clean up artifacts"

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
	@echo "Seeding test data..."
	poetry run python scripts/seed_test_data.py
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
