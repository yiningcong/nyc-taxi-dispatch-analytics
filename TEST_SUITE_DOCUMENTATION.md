# NYC Taxi Dispatch Analytics - Comprehensive Test Suite

## Overview

This document describes the comprehensive test suite created for the NYC Taxi Dispatch Analytics project, covering both Workflow 1 (real-time Kafka) and Workflow 2 (batch ETL via Airflow).

**Test files created: 9 files | ~3,500+ lines of test code**

---

## Directory Structure

```
tests/
├── fixtures/
│   ├── __init__.py
│   └── nyc_taxi_fixtures.py          # NYC taxi sample data based on TLC open data
├── workflow1/                        # Real-time Kafka pipeline tests
│   ├── __init__.py
│   ├── test_kafka_handlers_comprehensive.py
│   ├── test_data_validation_quality.py
│   └── test_workflow1_e2e_integration.py
├── workflow2/                        # Batch ETL pipeline tests
│   ├── __init__.py
│   ├── test_batch_analytics_pipelines.py
│   ├── test_preprocessing_pipelines.py
│   ├── test_dag_workflows.py
│   └── test_workflow2_e2e_integration.py
├── conftest.py                       # Pytest configuration (updated)
└── [existing tests]
```

---

## Test Data (NYC Taxi Fixtures)

**File:** `tests/fixtures/nyc_taxi_fixtures.py` (~400 lines)

### Available Fixtures

**Raw Trip Data:**
- `sample_taxi_trip_data()` - 10 realistic NYC taxi trips
- `sample_taxi_trip_with_nulls()` - Trips with missing/null fields for quality testing
- `invalid_trip_data()` - Trips with data quality issues (negative fare, zero distance)
- `empty_dataframe()` - Edge case: empty DataFrame

**Request & Entity Data:**
- `sample_ride_requests_data()` - 8 dispatch ride requests
- `sample_drivers_data()` - 5 driver profiles
- `sample_vehicles_data()` - 5 vehicle profiles
- `sample_dispatch_zones_data()` - 5 NYC zones

**Kafka Event Messages:**
- `sample_trip_created_event()` - Valid taxi.trip.created event
- `sample_ride_request_event()` - Valid ride.request.created event
- `sample_driver_status_event()` - Valid driver.status.updated event
- `sample_vehicle_status_event()` - Valid vehicle.status.updated event
- `malformed_kafka_event()` - Invalid event (missing required fields)

**Workflow 2 Outputs:**
- `sample_demand_heatmap_output()` - Demand heatmap by zone-hour
- `sample_supply_demand_imbalance()` - Supply-demand gap analysis
- `sample_driver_earnings_optimization()` - Driver shift recommendations

**Utilities:**
- `test_tenant_id` - Fixed UUID for reproducible tests
- `base_timestamp` - Common test timestamp

---

## Workflow 1 Tests (Real-Time Ingestion)

### 1. Kafka Handler Tests
**File:** `tests/workflow1/test_kafka_handlers_comprehensive.py` (~600 lines)

**Test Classes:**

| Class | Coverage | Tests |
|-------|----------|-------|
| `TestKafkaEventParsing` | Event parsing & schema validation | 6 |
| `TestMessageHandlerRouting` | Event routing to correct handlers | 3 |
| `TestTaxiTripEventHandling` | Trip creation, missing fields, edge cases | 5 |
| `TestRideRequestEventHandling` | Ride request processing | 3 |
| `TestDriverStatusEventHandling` | Driver status updates | 3 |
| `TestVehicleStatusEventHandling` | Vehicle status updates | 3 |
| `TestEventBatchProcessing` | Batch event handling | 2 |
| `TestEventSchemaValidation` | Pydantic schema validation | 3 |
| `TestEventErrorHandling` | Error handling & recovery | 3 |
| **Total** | **Event ingestion pipeline** | **31 tests** |

**Key Scenarios:**
- ✓ Valid event parsing and transformation
- ✓ Schema validation with Pydantic
- ✓ Malformed event handling
- ✓ Invalid timestamp handling
- ✓ Batch event processing
- ✓ Error logging and recovery

### 2. Data Validation Tests
**File:** `tests/workflow1/test_data_validation_quality.py` (~1,000 lines)

**Test Classes:**

| Class | Coverage | Tests |
|-------|----------|-------|
| `TestNullValueHandling` | Missing value detection & handling | 6 |
| `TestDataTypeValidation` | Data type checking | 6 |
| `TestBusinessRuleValidation` | Business logic rules | 11 |
| `TestZoneValidation` | Zone name/code validation | 4 |
| `TestTimestampValidation` | Timestamp validation | 3 |
| `TestDLQRoutingAndQualityFlags` | Dead Letter Queue routing | 4 |
| `TestAnomalyDetection` | Outlier detection | 3 |
| `TestEmptyDataHandling` | Edge cases with empty data | 3 |
| **Total** | **Data quality validation** | **40 tests** |

**Key Scenarios:**
- ✓ Null/missing value detection
- ✓ Data type validation (UUID, numeric, datetime)
- ✓ Business rule enforcement (positive distance, valid fare range)
- ✓ Temporal validation (dropoff > pickup)
- ✓ Zone name validation against NYC zone list
- ✓ Quality scoring (0-100)
- ✓ Anomaly detection (outliers, unusual fares)
- ✓ DLQ routing for critical errors
- ✓ Empty DataFrame handling

### 3. End-to-End Integration Tests
**File:** `tests/workflow1/test_workflow1_e2e_integration.py` (~400 lines)

**Test Classes:**

| Class | Coverage | Tests |
|-------|----------|-------|
| `TestWorkflow1KafkaToDatabase` | Kafka → PostgreSQL flow | 5 |
| `TestWorkflow1DataQualityInPipeline` | Quality checks in pipeline | 3 |
| `TestWorkflow1ConsumerLoop` | Consumer loop behavior | 3 |
| `TestWorkflow1MultiEventTypes` | Multiple event types | 2 |
| `TestWorkflow1PostgresConnectivity` | DB connectivity & error handling | 3 |
| `TestWorkflow1EndToEndScenarios` | Full scenario tests | 3 |
| **Total** | **End-to-end Workflow 1** | **19 tests** |

**Key Scenarios:**
- ✓ Trip events ingest to PostgreSQL
- ✓ Batch atomicity (all-or-nothing writes)
- ✓ Ride requests, driver status, vehicle status ingestion
- ✓ Invalid data rejection before DB
- ✓ Consumer resilience and graceful shutdown
- ✓ Mixed event type processing
- ✓ Peak hour traffic simulation (600 trips)
- ✓ Kafka disconnect recovery

---

## Workflow 2 Tests (Batch ETL)

### 1. Batch Analytics Pipeline Tests
**File:** `tests/workflow2/test_batch_analytics_pipelines.py` (~800 lines)

**Test Classes:**

| Class | Coverage | Tests |
|-------|----------|-------|
| `TestDemandHeatmapAnalyzer` | Hourly zone-level demand | 7 |
| `TestSupplyDemandImbalanceAnalyzer` | Supply-demand gap analysis | 6 |
| `TestDriverEarningsOptimizer` | Driver shift recommendations | 8 |
| `TestBatchAnalyticsEdgeCases` | Edge cases & error scenarios | 5 |
| `TestBatchAnalyticsWithMultipleTenants` | Multi-tenant isolation | 2 |
| **Total** | **Batch analytics logic** | **28 tests** |

**Key Scenarios:**
- ✓ Hourly zone heatmap generation
- ✓ Demand intensity calculation (0-1 normalized)
- ✓ Imbalance score calculation & categorization
- ✓ Surge pricing recommendation logic
- ✓ Expected earnings estimation
- ✓ Driver ranking by earnings potential
- ✓ Zone shift recommendations
- ✓ Zero-driver edge case handling
- ✓ Multi-tenant data isolation

### 2. Preprocessing Pipeline Tests
**File:** `tests/workflow2/test_preprocessing_pipelines.py` (~550 lines)

**Test Classes:**

| Class | Coverage | Tests |
|-------|----------|-------|
| `TestPreprocessingTripData` | Trip data normalization | 6 |
| `TestPreprocessingQualityFlags` | Quality flagging | 3 |
| `TestPreprocessingAggregations` | Data aggregations | 4 |
| `TestPreprocessingRetention` | Soft deletion handling | 2 |
| `TestPreprocessingWithEmptyData` | Empty data edge cases | 2 |
| **Total** | **Preprocessing logic** | **17 tests** |

**Key Scenarios:**
- ✓ Zone name normalization (lowercase, strip whitespace)
- ✓ Timestamp conversion to UTC
- ✓ Trip duration calculation
- ✓ Speed proxy calculation
- ✓ Trip distance classification (short/medium/long)
- ✓ Quality scoring based on field completeness
- ✓ Issue count aggregation
- ✓ Hourly/daily aggregations by zone
- ✓ Soft delete flag preservation

### 3. Airflow DAG Tests
**File:** `tests/workflow2/test_dag_workflows.py` (~900 lines)

**Test Classes:**

| Class | Coverage | Tests |
|-------|----------|-------|
| `TestMedalionETLDAGStructure` | DAG structure validation | 5 |
| `TestMedallionDAGTaskDependencies` | Task dependency chains | 4 |
| `TestWorkflow2TriggerFullTenantDAG` | Full tenant trigger DAG | 4 |
| `TestWorkflow2TriggerIncrementalDAG` | Incremental trigger DAG | 4 |
| `TestDispatchBatchAnalyticsDAG` | Batch analytics DAG | 4 |
| `TestDAGParameterization` | Parameter passing & configuration | 3 |
| `TestDAGErrorHandling` | Error handling & retry logic | 3 |
| `TestDAGScheduling` | Scheduling configuration | 3 |
| `TestDAGTesting` | DAG testability | 1 |
| `TestDAGIntegration` | DAG orchestration | 2 |
| **Total** | **DAG structure & orchestration** | **33 tests** |

**Key Scenarios:**
- ✓ DAG attributes validation (dag_id, owner, description)
- ✓ Task dependency verification
- ✓ Preprocessing tasks run first
- ✓ Enrichment depends on preprocessing
- ✓ Parallel execution verification
- ✓ Dynamic task creation per tenant
- ✓ XCom parameter passing (tenant_id)
- ✓ Branch logic on data changes
- ✓ Error retry configuration
- ✓ Dry-run mode support
- ✓ Scheduling (hourly medallion, daily batch)

### 4. Workflow 2 End-to-End Tests
**File:** `tests/workflow2/test_workflow2_e2e_integration.py` (~750 lines)

**Test Classes:**

| Class | Coverage | Tests |
|-------|----------|-------|
| `TestWorkflow2FullPipelineExecution` | Complete pipeline flow | 3 |
| `TestWorkflow2MultiTenantIsolation` | Tenant data isolation | 2 |
| `TestWorkflow2DataQualityThroughPipeline` | Quality throughout pipeline | 3 |
| `TestWorkflow2PerformanceAndScaling` | Performance at scale | 3 |
| `TestWorkflow2ErrorRecovery` | Error recovery mechanisms | 3 |
| `TestWorkflow2OutputValidation` | Output schema & data quality | 4 |
| `TestWorkflow2Monitoring` | Pipeline observability | 3 |
| `TestWorkflow2ReplayAndIdempotency` | Replay and idempotency | 2 |
| **Total** | **End-to-end Workflow 2** | **23 tests** |

**Key Scenarios:**
- ✓ Raw trips through full pipeline (preprocess → enrich → analytics)
- ✓ Medallion output feeds batch analytics
- ✓ DAG execution order verification
- ✓ Multi-tenant data isolation
- ✓ Concurrent tenant pipeline execution
- ✓ Invalid data rejection at preprocessing
- ✓ Quality flags carry through pipeline
- ✓ DLQ routing for critical failures
- ✓ 1000-trip batch processing
- ✓ 100k-trip scale analytics
- ✓ Task retry on transient failures
- ✓ Partial tenant failure isolation
- ✓ Output schema validation
- ✓ Demand heatmap, imbalance, earnings outputs
- ✓ Execution logging and metrics tracking
- ✓ Pipeline idempotency on replay

---

## Test Metrics

| Metric | Value |
|--------|-------|
| **Total Test Files** | 9 |
| **Total Test Cases** | **150+** |
| **Total Lines of Code** | ~3,500+ |
| **Workflow 1 Tests** | 90 tests |
| **Workflow 2 Tests** | 101 tests |
| **NYC Taxi Fixtures** | 18+ fixture functions |

---

## Running Tests

### Install Test Dependencies
```bash
poetry install --with dev
```

### Run All Tests
```bash
pytest tests/ -v                    # Verbose output
pytest tests/ --cov=src             # With coverage report
```

### Run Workflow 1 Tests Only
```bash
pytest tests/workflow1/ -v          # All Workflow 1 tests
pytest tests/workflow1/test_kafka_handlers_comprehensive.py -v
pytest tests/workflow1/test_data_validation_quality.py -v
```

### Run Workflow 2 Tests Only
```bash
pytest tests/workflow2/ -v          # All Workflow 2 tests
pytest tests/workflow2/test_batch_analytics_pipelines.py -v
pytest tests/workflow2/test_dag_workflows.py -v
```

### Run Specific Test Class
```bash
pytest tests/workflow1/test_kafka_handlers_comprehensive.py::TestKafkaEventParsing -v
```

### Run with Coverage Report
```bash
pytest tests/ -v --cov=src --cov-report=html
# View: htmlcov/index.html
```

---

## Test Pattern: AAA (Arrange-Act-Assert)

All tests follow the BMCL repo best practices:

```python
def test_example():
    # Arrange: Set up test data and mocks
    input_data = sample_taxi_trip_data()

    # Act: Execute the function/pipeline
    result = process_trips(input_data)

    # Assert: Verify the result
    assert len(result) == 10
    assert result['trip_distance'].min() > 0
```

---

## Parametrized Tests

Extensive use of `@pytest.mark.parametrize` for testing multiple scenarios:

```python
@pytest.mark.parametrize('zone', ['Downtown', 'Midtown', 'Uptown'])
def test_zone_validation(zone):
    """Test each zone validates correctly."""
    assert zone in VALID_ZONES
```

---

## Mock Usage

Minimal mocks following BMCL practices—only mock what the function actually uses:

```python
def test_db_write(test_db_interface):
    mock_db = MagicMock()
    mock_db.bulk_write.return_value = None

    # Don't add unnecessary mock properties
    # Only: bulk_write
```

---

## NYC Taxi Data Source

Fixtures based on patterns from:
- https://github.com/toddwschneider/nyc-taxi-data
- NYC TLC official open data
- Realistic trip distances, zones, fares, times

Example fixture data includes:
- Manhattan zones: Lower Manhattan, Midtown, Upper East Side, Harlem, etc.
- Realistic trip distances: 0.5-15 miles
- Realistic fares: $5-$50
- Timestamps in UTC

---

## Coverage Goals

**Current coverage areas:**
- Workflow 1 (Kafka → PostgreSQL): 90 tests across 3 files
- Workflow 2 (Batch ETL): 101 tests across 4 files
- Data validation: 40+ quality check tests
- Integration tests: 19 E2E tests for Workflow 1, 23 for Workflow 2

**Aim for 80%+ code coverage.** Run:
```bash
pytest tests/ --cov=src --cov-report=term-missing
```

---

## CI/CD Integration

Add to GitHub Actions `.github/workflows/test.yml`:

```yaml
name: Tests
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-python@v4
        with:
          python-version: '3.14'
      - run: poetry install --with dev
      - run: pytest tests/ -v --cov=src
```

---

## Next Steps

1. **Run tests**: `pytest tests/ -v`
2. **Review coverage**: `pytest tests/ --cov=src --cov-report=html`
3. **Add to CI/CD**: Configure GitHub Actions to run tests on PR
4. **Extend tests**: Add tests for API endpoints, additional edge cases
5. **Performance tests**: Add load tests for peak traffic scenarios

---

## References

- **BMCL Testing Best Practices**: `/Users/yiningcong_2024/bmcl-repo/BMCL_Service_Calculations_V2/.github/instructions/testing.instructions.md`
- **BMCL Example Tests**: Monthly split, GHG, weather normalization tests
- **Pytest Documentation**: https://docs.pytest.org/
- **NYC Taxi Data**: https://github.com/toddwschneider/nyc-taxi-data
