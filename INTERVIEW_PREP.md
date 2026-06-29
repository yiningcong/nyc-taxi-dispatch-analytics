# Interview Preparation Checklist

Use this checklist to prepare for data engineering interviews using the energy-data-pipeline project.

## 🎯 Interview Preparation Tracker

### Before Interview

- [ ] **Read all documentation**
  - [ ] README.md (quick overview)
  - [ ] ARCHITECTURE.md (understand data flow)
  - [ ] PROJECT_SUMMARY.md (key talking points)
  - [ ] DEPLOYMENT.md (cloud options)

- [ ] **Run the project locally**
  - [ ] `make quickstart` - get environment running
  - [ ] `make seed-data` - load test data
  - [ ] `make run-consumer` - start consumer
  - [ ] `make api-run` - start API
  - [ ] Test endpoints: `curl http://localhost:8000/docs`
  - [ ] Run tests: `make test`

- [ ] **Review code**
  - [ ] Walk through `src/config/settings.py` (configuration)
  - [ ] Understand `src/kafka_consumer/consumer.py` (main service)
  - [ ] Review `src/models/sqlalchemy_models.py` (database schema)
  - [ ] Check `src/api/query_api.py` (REST API)
  - [ ] Look at `src/utils/metrics.py` (monitoring)

- [ ] **Prepare technical explanations**
  - [ ] Draw architecture diagram (on whiteboard)
  - [ ] Explain data flow (Kafka → Consumer → DB → API)
  - [ ] Describe error handling and retries
  - [ ] Walk through one message from end-to-end

---

## 💬 Common Interview Questions & Answers

### Q1: "Walk me through your architecture"

**Answer Structure:**
1. Start with overview: "This is an event-driven data pipeline built with modern Python"
2. Describe layers:
   - Event source (Kafka)
   - Consumer (stateless, scalable)
   - Ingestion layer (raw data with idempotent upserts)
   - Transformation (dbt SQL)
   - Analytics layer (queryable data)
   - API (FastAPI)
3. Mention key features:
   - Idempotent processing (safe for retries)
   - Graceful shutdown (SIGTERM handling)
   - Health checks (database & Kafka connectivity)
4. Show diagram on whiteboard

**Where to Reference**:
- [ARCHITECTURE.md](ARCHITECTURE.md) - Data flow diagram
- [src/kafka_consumer/consumer.py](src/kafka_consumer/consumer.py) - Consumer implementation

---

### Q2: "How do you ensure data quality?"

**Answer Structure:**
1. Multiple layers of validation:
   - **Ingestion**: Pydantic schema validation (type checking, custom validators)
   - **Database**: UNIQUE constraints, NOT NULL constraints
   - **Transformation**: dbt data quality tests (relationships, uniqueness)
2. Give specific example:
   - Show postal_code validation in [src/models/schemas.py](src/models/schemas.py)
   - Explain `@field_validator` usage
3. Mention testing:
   - Unit tests for validators
   - Integration tests for full workflow
   - dbt tests for referential integrity

**Key Code References**:
- [src/models/schemas.py](src/models/schemas.py) - Pydantic validation
- [src/models/sqlalchemy_models.py](src/models/sqlalchemy_models.py) - Database constraints
- [dbt_transformations/models/sources.yml](dbt_transformations/models/sources.yml) - dbt tests

---

### Q3: "How do you handle errors and retries?"

**Answer Structure:**
1. Show retry implementation: Exponential backoff with jitter
2. Explain strategy:
   - Start with initial_delay (e.g., 1 second)
   - Multiply by exponential_base (e.g., 2) each attempt
   - Cap with max_delay (e.g., 60 seconds)
   - Add optional jitter to prevent thundering herd
3. Discuss fallback:
   - Graceful shutdown on persistent failures
   - Dead letter queue for investigation (future)
4. Show code: `@retry_with_backoff` decorator

**Key Code References**:
- [src/utils/errors.py](src/utils/errors.py) - Retry implementation
- [src/kafka_consumer/consumer.py](src/kafka_consumer/consumer.py) - Usage example

**Code Snippet to Explain**:
```python
@retry_with_backoff(
    config=RetryConfig(max_retries=3, exponential_base=2)
)
def risky_operation():
    # Automatically retries with exponential backoff
```

---

### Q4: "How would you scale this to handle 1 million events/day?"

**Answer Structure:**
1. **Current capacity**:
   - Single consumer: ~100K events/hour
   - Typical 1M events/day = ~42K events/hour average
   - Already handles 10x with one instance

2. **Scaling strategy**:
   - **Kafka**: Increase partition count (e.g., 6 partitions)
   - **Consumer**: Run multiple instances (Kafka rebalances work)
   - **Database**: Add connection pooling, optimize queries
   - **Monitoring**: Track lag and throughput

3. **Specific implementation**:
   - Kubernetes Horizontal Pod Autoscaler (scale by CPU/memory)
   - Database indexing on frequently queried columns
   - Batch writes to reduce round-trips

4. **Show deployment approach**:
   - Reference [DEPLOYMENT.md](DEPLOYMENT.md) - Kubernetes section
   - Show deployment manifest with `replicas: 5`

**Key References**:
- [DEPLOYMENT.md](DEPLOYMENT.md#kubernetes) - K8s scaling
- [src/db_interface/interface.py](src/db_interface/interface.py) - Connection pooling

---

### Q5: "What about monitoring and observability?"

**Answer Structure:**
1. **Three pillars**:
   - **Metrics**: Prometheus (latency, throughput, errors)
   - **Logs**: Structured JSON (searchable, parseable)
   - **Health**: HTTP endpoints (/health, /metrics)

2. **Specific metrics**:
   - `messages_processed` - total count by status
   - `ingestion_latency_seconds` - p50, p95, p99
   - `database_operations` - connection pool usage
   - Consumer lag (Kafka metric)

3. **Implementation**:
   - Show decorator: `@track_message_processing`
   - Show logging: JSON with extra_fields
   - Show health check: `GET /health`

4. **Alerting (future)**:
   - High error rate (> 1%)
   - Consumer lag (> 10K messages)
   - Latency spike (p99 > 500ms)

**Key Code References**:
- [src/utils/metrics.py](src/utils/metrics.py) - Prometheus setup
- [src/utils/logging.py](src/utils/logging.py) - Structured logging
- [src/api/query_api.py](src/api/query_api.py) - Health endpoints

---

### Q6: "How would you deploy this to production?"

**Answer Structure:**
1. **Containerization**:
   - Multi-stage Docker build (optimized to 200MB)
   - Non-root user for security
   - Health checks in image

2. **Orchestration options**:
   - **Kubernetes** (preferred): Full manifests available
   - **AWS ECS**: Task definition + service
   - **Azure**: Container Instances or ACS
   - **GCP**: Cloud Run or GKE

3. **Configuration management**:
   - ConfigMaps for non-sensitive data
   - Secrets for passwords/tokens
   - Environment-specific overlays

4. **Example walkthrough**:
   - Show Dockerfile optimization: `docker build -f docker/Dockerfile.consumer`
   - Show K8s deployment: Manifest with replicas, health checks, pod disruption budgets
   - Show CI/CD: GitHub Actions workflow

**Key References**:
- [DEPLOYMENT.md](DEPLOYMENT.md) - Complete deployment guide
- [docker/Dockerfile.consumer](docker/Dockerfile.consumer) - Container build
- [.github/workflows/ci.yml](.github/workflows/ci.yml) - GitHub Actions

---

### Q7: "What design patterns are you using?"

**Answer Structure**:
1. **Consumer Pattern** (Kafka):
   - Stateless consumers enable scaling
   - Consumer group handles rebalancing
   - Idempotent processing ensures correctness

2. **Repository Pattern** (Database):
   - DBInterface abstracts SQL details
   - Enables easy testing and refactoring

3. **Dependency Injection** (FastAPI):
   - Dependencies injected via `Depends()`
   - Makes testing easier
   - Clear intent about requirements

4. **Error Handling Pattern**:
   - Custom exceptions (ValidationError, DatabaseError)
   - Exponential backoff for transient failures
   - Circuit breaker prevents cascading failures

5. **Configuration Pattern**:
   - Pydantic BaseSettings for validation
   - Computed fields bridge flat env vars to nested config
   - Type-safe configuration throughout

**Where to Show**:
- [src/kafka_consumer/consumer.py](src/kafka_consumer/consumer.py)
- [src/db_interface/interface.py](src/db_interface/interface.py)
- [src/config/settings.py](src/config/settings.py)

---

### Q8: "Walk me through your testing strategy"

**Answer Structure**:
1. **Test pyramid** (unit → integration → performance):
   - **Unit tests** (fastest, most tests): Function-level logic
   - **Integration tests** (medium): End-to-end workflows
   - **Performance tests** (slowest, few): Benchmark suite

2. **Test isolation**:
   - Fresh database for each test (session fixture)
   - Mocked external dependencies
   - Predictable test data

3. **Coverage**:
   - Target: 80%+ code coverage
   - Critical paths (consumer, database): 100%
   - Run with: `make test` (generates coverage report)

4. **Specific examples**:
   - Show conftest.py: Database fixtures
   - Show test file: Integration test with assertions
   - Show benchmark.py: Performance testing

**Key References**:
- [tests/conftest.py](tests/conftest.py) - Test fixtures
- [tests/integration/test_ingestion.py](tests/integration/test_ingestion.py) - Example tests
- [scripts/benchmark.py](scripts/benchmark.py) - Performance benchmarks

---

### Q9: "What would you do differently if starting over?"

**Honest Answer**:
1. **Still use same stack** - Kafka, PostgreSQL, Python are proven
2. **Consider improvements**:
   - Add schema registry (Confluent Schema Registry) for Kafka
   - Implement schema versioning from day 1
   - Add data lineage tracking (OpenLineage)
   - Consider CDC (Change Data Capture) for incremental loads
3. **For scale**:
   - Plan for time-series database (TimescaleDB, InfluxDB)
   - Implement caching layer (Redis) early
   - Add async processing queue (Celery) for heavy work

---

### Q10: "Tell me about a challenge you solved"

**Example Answer - Idempotency**:
"One challenge was ensuring idempotent message processing. If Kafka messages are replayed (due to crashes), we need to avoid duplicate data.

Solution: Used `ON CONFLICT (building_id) DO UPDATE SET` for upserts. This ensures:
1. First time: Inserts new record
2. Retry: Updates existing record (no duplicates)
3. Safe for at-least-once delivery model

Verified with integration tests that simulate message replays."

**Code Reference**: [src/db_interface/interface.py](src/db_interface/interface.py) - insert_building method

---

## 📋 Technical Deep Dives

### Understanding the Consumer Flow

Practice explaining this sequence:

1. **Kafka message arrives**
   - Event: `{"event_type": "building.created", "building_id": "BLDG-001", ...}`

2. **Validation layer**
   - Pydantic schema validates event structure
   - Custom validators check business rules
   - Rejects invalid messages immediately

3. **Routing layer**
   - Message type → Handler mapping
   - EVENT_SCHEMA_MAP determines which handler to call

4. **Processing layer**
   - Database connection with pooling
   - Insert with ON CONFLICT handling
   - Verification that record exists

5. **Monitoring layer**
   - Prometheus counter incremented
   - Structured log with correlation ID
   - Latency recorded in histogram

6. **Error handling**
   - Exceptions caught and logged
   - Retry logic with exponential backoff
   - Dead letter queue for persistent failures (future)

**Where to Learn**: [src/kafka_consumer/message_handler.py](src/kafka_consumer/message_handler.py)

---

### Understanding the Data Layers

Practice explaining three-layer architecture:

**Layer 1: Ingestion** (`ingestion` schema)
- Raw data as received from Kafka
- Minimal transformation
- Table structure mirrors event schema
- Example: `raw_buildings`, `raw_addresses`, `raw_meter_readings`

**Layer 2: Transformation** (dbt models)
- Staging layer: Clean & standardize (SQL views)
- Intermediate: Complex logic and aggregations
- Marts layer: Business-ready dimensions & facts

**Layer 3: Analytics** (`analytics` schema)
- Ready for BI tools and dashboards
- Dimension tables: `dim_buildings`, `dim_addresses`
- Fact tables: `fact_meter_readings`

**Where to Learn**:
- [ARCHITECTURE.md](ARCHITECTURE.md) - Data flow diagram
- [dbt_transformations/dbt_project.yml](dbt_transformations/dbt_project.yml) - Config
- [dbt_transformations/models/sources.yml](dbt_transformations/models/sources.yml) - Source definitions

---

## 🎤 Practice Session Checklist

**Day Before Interview**:
- [ ] Run `make quickstart` - verify everything works
- [ ] `make test` - ensure all tests pass
- [ ] Review ARCHITECTURE.md once
- [ ] Re-read PROJECT_SUMMARY.md

**Interview Day**:
- [ ] Have laptop ready with project open
- [ ] Keep [ARCHITECTURE.md](ARCHITECTURE.md) bookmarked
- [ ] Whiteboard access ready for diagrams
- [ ] Reference [PROJECT_SUMMARY.md](PROJECT_SUMMARY.md) for talking points

**During Interview**:
- [ ] Listen carefully to the question
- [ ] Take 5 seconds to think before answering
- [ ] Refer to specific code files when possible
- [ ] Draw diagrams (architecture, data flow)
- [ ] Offer to show code or run the project
- [ ] Ask clarifying questions if needed

---

## 🎁 Additional Interview Tips

1. **Prepare to explain why you built it**
   - "Demonstrate enterprise data engineering practices"
   - "Show production-ready error handling and monitoring"
   - "Showcase understanding of modern data stack"

2. **Have quick demos ready**
   - `make test` - show tests running
   - API endpoints - show `/docs` Swagger UI
   - Prometheus metrics - show active metrics
   - Database queries - show schema and data

3. **Know your trade-offs**
   - "I chose Kafka for reliability, not for speed"
   - "Pydantic v2 for type safety and validation"
   - "dbt for SQL maintainability and testing"

4. **Be ready to scale the conversation**
   - **Deeper**: "Let me show you the consumer error handling logic"
   - **Broader**: "This pattern extends to X, Y, Z scenarios"
   - **Simpler**: "At a high level, events flow through these 5 stages"

5. **Ask intelligent questions**
   - "What's your current message volume and growth?"
   - "Do you use event schemas or document conventions?"
   - "How do you handle data quality in your pipelines?"
   - "What's your approach to testing data systems?"

---

## 📞 Quick Reference During Interview

Keep this available:

| Topic | Reference | Key File |
|-------|-----------|----------|
| Architecture | High-level overview | [ARCHITECTURE.md](ARCHITECTURE.md) |
| Error Handling | Retry logic | [src/utils/errors.py](src/utils/errors.py) |
| Consumer | Main service | [src/kafka_consumer/consumer.py](src/kafka_consumer/consumer.py) |
| Monitoring | Metrics & logs | [src/utils/metrics.py](src/utils/metrics.py) |
| Database | ORM models | [src/models/sqlalchemy_models.py](src/models/sqlalchemy_models.py) |
| Validation | Schemas | [src/models/schemas.py](src/models/schemas.py) |
| Deployment | Cloud options | [DEPLOYMENT.md](DEPLOYMENT.md) |
| Tests | Fixtures | [tests/conftest.py](tests/conftest.py) |

---

**Good luck with your interviews! 🚀**

Remember: This project demonstrates you understand production data systems, modern Python, and the full data stack. Be confident in discussing the choices you made and why they matter.
