.PHONY: help setup test lint format docker-up docker-down init-db dispatch-init-db run-consumer seed-data real-data-month clean dbt-run dbt-test dbt-lint dbt-format dbt-docs api-run pre-commit-install docker-build-consumer-image k8s-apply k8s-delete k8s-port-forward-api k8s-create-secret airflow-helm-install airflow-helm-uninstall airflow-port-forward-web airflow-trigger-workflow2-full airflow-trigger-workflow2-incremental bootstrap airflow-init-local airflow-local-standalone airflow-local-api airflow-prepare-auth airflow-stop-local kafka-e2e kafka-e2e-keep-running ci-test-docker ci-test-docker-local atlas-migrate-diff atlas-migrate-apply atlas-migrate-hash

help:
	@echo "NYC Taxi Dispatch Analytics - Available Commands"
	@echo "=================================================="
	@echo "SETUP & ENVIRONMENT"
	@echo "  make setup              - Install dependencies & hooks"
	@echo "  make bootstrap          - One-time setup for new clones"
	@echo "  make docker-up          - Start Docker containers"
	@echo "  make docker-down        - Stop Docker containers"
	@echo "  make init-db            - Initialize database schema"
	@echo "  make dispatch-init-db   - Initialize dispatch demo DB from migration SQL"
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
	@echo "DATABASE MIGRATIONS (Atlas - for ingestion layer)"
	@echo "  make atlas-migrate-diff  - Generate migrations from ORM changes"
	@echo "  make atlas-migrate-apply - Apply pending migrations to DB"
	@echo "  make atlas-migrate-hash  - Recompute migration hashes (after manual edits)"
	@echo ""
	@echo "DBT TRANSFORMATIONS (for preprocessed & calculations layers)"
	@echo "  make dbt-run            - Run dbt models"
	@echo "  make dbt-test           - Run dbt data quality tests"
	@echo "  make dbt-lint           - Check dbt SQL style (SQLFluff)"
	@echo "  make dbt-format         - Auto-format dbt SQL"
	@echo "  make dbt-docs           - Generate dbt documentation"
	@echo ""
	@echo "RUNNING SERVICES"
	@echo "  make run-consumer       - Start Kafka consumer"
	@echo "  make api-run            - Start FastAPI query server"
	@echo "  make airflow-local-standalone - Run Airflow all-in-one at localhost:8080"
	@echo "  make airflow-local-api  - Run Airflow API server at localhost:8080"
	@echo "  make seed-data          - Generate & load test data"
	@echo "  make real-data-month MONTH=2026-01 - Import one month TLC data and run workflows"
	@echo "  make produce-tlc-data MONTH=2026-01 - Publish TLC data to Kafka topics"
	@echo "  make ingest-tlc-month MONTH=2026-01 - Ingest TLC data directly via workflows"
	@echo "  make kafka-e2e          - Run Kafka -> Postgres -> API verification"
	@echo "  make kafka-e2e-keep-running - Same verification but leave API + consumer up"
	@echo "  make airflow-trigger-workflow2-full - Trigger full Workflow 2 orchestration"
	@echo "  make airflow-trigger-workflow2-incremental - Trigger incremental Workflow 2 orchestration"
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
	@echo "  make ci-test-docker     - Clean Docker E2E verification"
	@echo "  make ci-test-docker-local - Clean E2E run that leaves services running"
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
	docker-compose exec -T postgres psql -U postgres -c "CREATE DATABASE dispatch_analytics_test;" || true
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
	poetry run python scripts/kafka/run_local_e2e.py --setup-only
	@echo "✓ Database schema initialized!"

dispatch-init-db:
	@echo "Initializing dispatch demo database from repo migration SQL..."
	poetry run python scripts/kafka/run_local_e2e.py --setup-only
	@echo "✓ Dispatch demo database initialized!"

run-consumer:
	@echo "Starting Kafka consumer..."
	@echo "Make sure Docker containers are running: make docker-up"
	poetry run python -m src.kafka_consumer.consumer

seed-data:
	@echo "Seeding dispatch test data (10 vehicles x 30 trips)..."
	poetry run python scripts/seed_test_data.py 10 30
	@echo "✓ Dispatch test data seeded!"

real-data-month:
	@if [ -z "$(MONTH)" ]; then \
		echo "Usage: make real-data-month MONTH=YYYY-MM [CAR_TYPE=yellow] [MAX_DAY_ZONE_ROWS=2000]"; \
		exit 1; \
	fi
	@echo "Importing one month of TLC data for $(MONTH) and running workflow 1 + workflow 2..."
	poetry run python scripts/run_real_data_workflows.py \
		--month $(MONTH) \
		--car-type $${CAR_TYPE:-yellow} \
		--max-day-zone-rows $${MAX_DAY_ZONE_ROWS:-2000}
	@echo "✓ One-month import and workflow run complete!"

produce-tlc-data:
	@if [ -z "$(MONTH)" ]; then \
		echo "Usage: make produce-tlc-data MONTH=YYYY-MM [MAX_ROWS=10000] [CAR_TYPE=yellow]"; \
		echo "Example: make produce-tlc-data MONTH=2026-01 MAX_ROWS=5000"; \
		exit 1; \
	fi
	@echo "Publishing TLC trip data for $(MONTH) to Kafka topics..."
	poetry run python scripts/kafka/produce_tlc_data.py \
		--month $(MONTH) \
		--car-type $${CAR_TYPE:-yellow} \
		--max-rows $${MAX_ROWS:-} \
		--bootstrap-servers 127.0.0.1:9092
	@echo "✓ TLC data published to Kafka!"

ingest-tlc-month:
	@if [ -z "$(MONTH)" ]; then \
		echo "Usage: make ingest-tlc-month MONTH=YYYY-MM [MAX_ROWS=10000] [CAR_TYPE=yellow]"; \
		echo "Example: make ingest-tlc-month MONTH=2026-01 MAX_ROWS=5000"; \
		exit 1; \
	fi
	@echo "Ingesting TLC data for $(MONTH) via workflows (direct DB path)..."
	poetry run python scripts/run_real_data_workflows.py \
		--source tlc \
		--month $(MONTH) \
		--car-type $${CAR_TYPE:-yellow} \
		--max-day-zone-rows $${MAX_ROWS:-}
	@echo "✓ TLC month ingested and workflows complete!"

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
	@echo "  3. Seed dispatch data: make seed-data"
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

dbt-lint:
	@echo "Checking dbt SQL style with SQLFluff..."
	cd dbt_transformations && poetry run sqlfluff lint models/ --dialect postgres
	@echo "✓ dbt lint complete!"

dbt-format:
	@echo "Auto-formatting dbt SQL with SQLFluff..."
	cd dbt_transformations && poetry run sqlfluff fix models/ --dialect postgres
	@echo "✓ dbt format complete!"

dbt-docs:
	@echo "Generating dbt documentation..."
	cd dbt_transformations && poetry run dbt docs generate --profiles-dir ./profiles
	cd dbt_transformations && poetry run dbt docs serve --profiles-dir ./profiles
	@echo "✓ dbt docs available at http://localhost:8000"

atlas-create-dev-db:
	@echo "Creating Atlas scratch database (dispatch_analytics_db_atlas)..."
	@docker-compose exec -T postgres psql -U postgres -c "CREATE DATABASE dispatch_analytics_db_atlas;" 2>&1 | grep -v 'already exists' || true
	@docker-compose exec -T postgres psql -U postgres -d dispatch_analytics_db_atlas -c "CREATE SCHEMA IF NOT EXISTS ingestion;" 2>&1 | true
	@echo "✓ Atlas dev database ready"

atlas-migrate-diff: atlas-create-dev-db
	@echo "Generating migrations from ORM changes (src/models/ingestion/)..."
	@echo "Atlas compares ingestion ORM models against dispatch_analytics_db ingestion schema"
	poetry run atlas migrate diff \
		--env dev \
		--var server=localhost \
		--var port=5433 \
		--var password=password \
		--var db_name=dispatch_analytics_db
	@echo "✓ Migration generated (if changes detected)"

atlas-migrate-apply:
	@echo "Applying pending Atlas migrations..."
	poetry run atlas migrate apply \
		--env dev \
		--var server=localhost \
		--var port=5433 \
		--var password=password \
		--var db_name=dispatch_analytics_db
	@echo "✓ Migrations applied!"

atlas-migrate-hash:
	@echo "Recomputing Atlas migration hashes (use after manual SQL edits)..."
	poetry run atlas migrate hash --dir file://migrations
	@echo "✓ Migration hashes recomputed!"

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
	@echo "Running dispatch performance benchmarks..."
	poetry run python scripts/benchmark.py

integration-test:
	@echo "Running full integration tests..."
	pytest tests/integration/ -v --tb=short

kafka-e2e:
	@echo "Running dispatch Kafka -> Postgres -> API verification..."
	poetry run python scripts/kafka/run_local_e2e.py
	@echo "✓ Dispatch Kafka E2E verification passed!"

kafka-e2e-keep-running:
	@echo "Running dispatch Kafka -> Postgres -> API verification and leaving services up..."
	poetry run python scripts/kafka/run_local_e2e.py --clean --keep-running
	@echo "✓ Verification passed. API and consumer are still running."

# Developer workflow
dev-setup: setup pre-commit-install docker-up init-db
	@echo "✓ Development environment ready!"

# CI simulation (what GitHub Actions runs)
ci-check: lint test
	@echo "✓ CI checks passed!"

ci-test-docker:
	@echo "Running clean Docker E2E verification..."
	poetry run python scripts/kafka/run_local_e2e.py --clean --teardown
	@echo "✓ ci-test-docker completed successfully!"

ci-test-docker-local:
	@echo "Running clean local E2E flow and leaving services available..."
	poetry run python scripts/kafka/run_local_e2e.py --clean --keep-running
	@echo "✓ ci-test-docker-local completed successfully!"

docker-build-consumer-image:
	@echo "Building k8s app image..."
	docker build -f docker/Dockerfile.consumer -t nyc-taxi-dispatch-analytics:latest .
	@echo "✓ Image built: nyc-taxi-dispatch-analytics:latest"

k8s-create-secret:
	@echo "Creating Kubernetes secret (nyc-taxi-dispatch-analytics namespace)..."
	kubectl create namespace nyc-taxi-dispatch-analytics --dry-run=client -o yaml | kubectl apply -f -
	kubectl create secret generic nyc-taxi-dispatch-analytics-secrets \
		--from-literal=DB_USERNAME=postgres \
		--from-literal=DB_PASSWORD=password \
		-n nyc-taxi-dispatch-analytics \
		--dry-run=client -o yaml | kubectl apply -f -
	@echo "✓ Secret upserted: nyc-taxi-dispatch-analytics-secrets"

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
	kubectl -n nyc-taxi-dispatch-analytics port-forward service/query-api 8000:8000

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
