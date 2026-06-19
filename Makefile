.PHONY: help setup test lint format docker-up docker-down init-db run-consumer seed-data clean dbt-run dbt-test api-run pre-commit-install docker-build-consumer-image k8s-apply k8s-delete k8s-port-forward-api k8s-create-secret airflow-helm-install airflow-helm-uninstall airflow-port-forward-web airflow-trigger-workflow2-full airflow-trigger-workflow2-incremental bootstrap airflow-init-local airflow-local-standalone airflow-local-api airflow-prepare-auth airflow-stop-local

help:
	@echo "Energy Data Pipeline - Available Commands"
	@echo "=========================================="
	@echo "SETUP & ENVIRONMENT"
	@echo "  make setup              - Install dependencies & hooks"
	@echo "  make bootstrap          - One-time setup for new clones"
	@echo "  make docker-up          - Start Docker containers"
	@echo "  make docker-down        - Stop Docker containers"
	@echo "  make init-db            - Initialize database schema"
	@echo "  make airflow-stop-local - Stop local Airflow processes on this machine"
	@echo "  make airflow-prepare-auth - Write local dev Airflow credentials"
	@echo "  make airflow-init-local - Initialize Airflow metadata DB"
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
	@echo "  make airflow-local-standalone - Run Airflow all-in-one at localhost:8080"
	@echo "  make airflow-local-api  - Run Airflow API server at localhost:8080"
	@echo "  make seed-data          - Generate & load test data"
	@echo "  make airflow-trigger-workflow2-full - Trigger full Workflow 2 orchestration"
	@echo "  make airflow-trigger-workflow2-incremental - Trigger incremental Workflow 2 orchestration"
	@echo ""
	@echo "dbt TRANSFORMATIONS"
	@echo "  make dbt-run            - Run dbt models"
	@echo "  make dbt-test           - Run dbt tests (data quality)"
	@echo "  make dbt-docs           - Generate dbt documentation"
	@echo ""
	@echo "KUBERNETES"
	@echo "  make docker-build-consumer-image - Build app image for k8s"
	@echo "  make k8s-create-secret  - Create DB secret in k8s namespace"
	@echo "  make k8s-apply          - Deploy k8s stack (Workflow 1 + API)"
	@echo "  make k8s-delete         - Delete k8s stack"
	@echo "  make k8s-port-forward-api - Expose API at localhost:8000"
	@echo "  make airflow-helm-install - Install Airflow (Workflow 2) via Helm"
	@echo "  make airflow-helm-uninstall - Uninstall Airflow Helm release"
	@echo "  make airflow-port-forward-web - Expose Airflow UI at localhost:8080"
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

bootstrap: setup docker-up init-db airflow-prepare-auth airflow-init-local
	@echo "✓ Bootstrap complete!"
	@echo "  FastAPI stack: make run-consumer + make api-run"
	@echo "  Airflow UI:    make airflow-local-standalone"
	@echo "  Airflow creds: admin / admin"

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

docker-build-consumer-image:
	@echo "Building k8s app image..."
	docker build -f docker/Dockerfile.consumer -t energy-data-pipeline-consumer:latest .
	@echo "✓ Image built: energy-data-pipeline-consumer:latest"

k8s-create-secret:
	@echo "Creating Kubernetes secret (energy-pipeline namespace)..."
	kubectl create namespace energy-pipeline --dry-run=client -o yaml | kubectl apply -f -
	kubectl create secret generic energy-pipeline-secrets \
		--from-literal=DB_USERNAME=postgres \
		--from-literal=DB_PASSWORD=password \
		-n energy-pipeline \
		--dry-run=client -o yaml | kubectl apply -f -
	@echo "✓ Secret upserted: energy-pipeline-secrets"

k8s-apply:
	@echo "Applying Kubernetes manifests..."
	kubectl apply -k k8s/base
	@echo "✓ Kubernetes resources applied"

k8s-delete:
	@echo "Deleting Kubernetes manifests..."
	kubectl delete -k k8s/base --ignore-not-found
	@echo "✓ Kubernetes resources deleted"

k8s-port-forward-api:
	@echo "Port-forwarding API service to localhost:8000"
	kubectl -n energy-pipeline port-forward service/query-api 8000:8000

airflow-helm-install:
	@echo "Installing Airflow Helm chart (namespace: airflow)..."
	helm repo add apache-airflow https://airflow.apache.org || true
	helm repo update
	kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f -
	helm upgrade --install airflow apache-airflow/airflow \
		--namespace airflow \
		-f k8s/airflow/values.yaml
	@echo "✓ Airflow installed"

airflow-helm-uninstall:
	@echo "Uninstalling Airflow Helm release..."
	helm uninstall airflow -n airflow || true
	@echo "✓ Airflow uninstalled"

airflow-port-forward-web:
	@echo "Port-forwarding Airflow UI to localhost:8080"
	kubectl -n airflow port-forward svc/airflow-webserver 8080:8080

airflow-trigger-workflow2-full:
	@echo "Triggering Workflow 2 full-tenant orchestrator DAG"
	airflow dags trigger workflow2-trigger-full-tenant

airflow-trigger-workflow2-incremental:
	@echo "Triggering Workflow 2 incremental orchestrator DAG"
	airflow dags trigger workflow2-trigger-incremental

airflow-init-local:
	@echo "Initializing Airflow metadata in local AIRFLOW_HOME..."
	AIRFLOW_HOME="$(PWD)/airflow" poetry run airflow db migrate
	@echo "✓ Airflow metadata initialized at $(PWD)/airflow"

airflow-prepare-auth:
	@echo "Preparing deterministic local Airflow credentials..."
	AIRFLOW_HOME="$(PWD)/airflow" poetry run python -c 'import json, os; p=os.path.join(os.environ["AIRFLOW_HOME"], "simple_auth_manager_passwords.json.generated"); open(p, "w").write(json.dumps({"admin":"admin"})); print("Wrote", p)'
	@echo "✓ Local Airflow login set to admin / admin"

airflow-stop-local:
	@echo "Stopping local Airflow processes..."
	pkill -f "airflow api-server|airflow standalone|airflow webserver|airflow scheduler|airflow dag-processor" >/dev/null 2>&1 || true
	@echo "✓ Local Airflow processes stopped"

airflow-local-standalone: airflow-stop-local
	@echo "Starting Airflow standalone at http://localhost:8080"
	@echo "Dev mode auth enabled: page opens without manual login"
	@echo "Use Ctrl+C to stop."
	AIRFLOW_HOME="$(PWD)/airflow" AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True poetry run airflow standalone

airflow-local-api: airflow-stop-local
	@echo "Starting Airflow API server at http://localhost:8080"
	@echo "Use Ctrl+C to stop."
	AIRFLOW_HOME="$(PWD)/airflow" AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True poetry run airflow api-server --port 8080
