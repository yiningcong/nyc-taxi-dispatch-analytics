# NYC Taxi Dispatch - BMCL Alignment Summary

This document summarizes how the NYC taxi dispatch repository has been structured to follow BMCL's architectural patterns and best practices.

## ✅ Alignment Checklist

### 1. Table Creation & Governance

- ✅ **SQLAlchemy ORM Models** → `src/models/sqlalchemy_models.py`
  - All ingestion layer tables defined as ORM models
  - Matches BMCL's approach of defining schema in Python

- ✅ **Atlas Migration Management** → `atlas.hcl` + `migrations/`
  - Atlas introspects ORM models and generates migrations
  - Version-controlled SQL migrations in `migrations/` folder
  - Follows BMCL's exact pattern

- ✅ **dbt-Managed Tables** → Excluded from Atlas
  - `atlas.hcl` has exclude lists for all dbt-managed tables
  - Preprocessed and calculations layers managed 100% by dbt
  - No conflicts between Atlas and dbt

- ✅ **Documentation** → `TABLE_GOVERNANCE.md`
  - Clear explanation of which tables are managed by whom
  - Workflows for adding new tables
  - Governance model explained

### 2. Three-Layer Medallion Architecture

- ✅ **Ingestion Layer** (Atlas-managed)
  - `ingestion` schema with raw tables
  - `raw_taxi_trips`, `raw_vehicles`, `raw_drivers`, `ride_requests`, `raw_dispatch_zones`
  - Kafka consumer writes to these tables

- ✅ **Preprocessed Layer** (dbt-managed)
  - `dbt_transformations/models/preprocessed/` with incremental models
  - `prep_zone_activity`, `prep_zone_supply`
  - Aggregations and light transformations only

- ✅ **Calculations/Dispatch Layer** (dbt-managed)
  - `dbt_transformations/models/calculations/` with business logic
  - `zone_hotspot`, `dispatch_demand_forecast`, `driver_shift_assignment`
  - All business formulas encoded in SQL

### 3. Database Interface

- ✅ **Command Pattern** → `src/db_interface/`
  - DBInterface uses command factory for database operations
  - Bulk read/write workflows for efficient operations

- ✅ **Entity Mappings** → `src/db_interface/entity_mappings.py`
  - Maps ORM class names to table names
  - Centralized schema knowledge

- ✅ **Soft Delete Pattern**
  - `is_deleted` boolean column on all tables
  - Filtering via `apply_standard_filters()` macro in dbt

### 4. Configuration Management

- ✅ **Environment Settings** → `src/config/settings.py`
  - Pydantic BaseSettings for environment variable loading
  - DatabaseConfig class for database configuration
  - KafkaConfig class for Kafka configuration

- ✅ **Schema Definitions**
  - `db_schema` configurable per environment
  - Supports multi-schema architectures (ingestion, dispatch)

### 5. dbt Structure

- ✅ **Three-Tier Model Organization**
  - Staging: `models/staging/` (views)
  - Preprocessed: `models/preprocessed/` (incremental)
  - Calculations: `models/calculations/` (incremental)

- ✅ **Macros** → `dbt_transformations/macros/`
  - `apply_standard_filters()` - soft delete filtering
  - `generate_surrogate_key()` - deterministic key generation

- ✅ **Testing** → `dbt_transformations/tests/`
  - Data tests in `schema.yml` (not_null, unique, relationships)
  - Unit tests in YAML files with mock data

- ✅ **Source Definitions** → `dbt_transformations/models/sources.yml`
  - Kafka raw data defined as sources
  - Single source of truth for raw data references

### 6. Migration Management

- ✅ **Atlas Configuration** → `atlas.hcl`
  - SQLAlchemy introspection enabled
  - Environment-specific profiles (dev, test, prod)
  - Exclude lists for dbt-managed tables

- ✅ **Migration Tracking** → `migrations/` folder
  - Timestamped SQL files (e.g., `20260623103000_*.sql`)
  - Version control for schema changes
  - Baseline support for production

### 7. Development Workflow

- ✅ **Makefile Targets**
  - `make setup` - Install dependencies
  - `make atlas-migrate-diff` - Generate migrations from ORM
  - `make atlas-migrate-apply` - Apply migrations
  - `make dbt-run` / `make dbt-test` - dbt operations
  - `make dbt-lint` / `make dbt-format` - Code quality
  - `make kafka-e2e` - End-to-end verification
  - `make ci-test-docker` - Clean Docker E2E

- ✅ **Pre-commit Hooks** → `.pre-commit-config.yaml`
  - Ruff for Python linting/formatting
  - SQLFluff for SQL linting
  - YAML validation

- ✅ **Testing Structure** → `tests/` directory
  - Unit tests with pytest
  - Mock-based isolation
  - Coverage reporting

### 8. Dependency Management

- ✅ **Poetry Lock** → `pyproject.toml` + `poetry.lock`
  - Version-pinned dependencies
  - Reproducible builds
  - Dev dependencies clearly separated

- ✅ **New Dependencies Added**
  - `atlas-cli` - For Atlas migrations
  - `atlas-provider-sqlalchemy` - SQLAlchemy introspection

### 9. Documentation

- ✅ **Architecture Documentation**
  - `TABLE_GOVERNANCE.md` - Clear governance model
  - `dbt_project.yml` - dbt configuration explained
  - `atlas.hcl` - Migration strategy documented

- ✅ **Code Comments**
  - ORM models document schema intent
  - dbt models include business logic comments
  - Macros are self-documenting

## 📊 Comparison with BMCL

| Feature | BMCL Pattern | NYC Taxi Implementation |
|---------|--------------|------------------------|
| ORM Framework | SQLAlchemy | ✅ SQLAlchemy (`sqlalchemy_models.py`) |
| Migration Tool | Atlas | ✅ Atlas with SQLAlchemy provider |
| Migration Storage | `migration/*.sql` | ✅ `migrations/*.sql` |
| dbt Layers | 3 (staging/preprocessed/calculations) | ✅ 3 layers (staging/preprocessed/calculations) |
| Soft Delete Pattern | `is_deleted` + macro | ✅ Same pattern |
| Macros | apply_standard_filters, generate_surrogate_key | ✅ Same macros |
| Database Interface | Command pattern | ✅ Command pattern (DBInterface) |
| Testing | dbt data tests + unit tests | ✅ Same approach |
| Config Management | Pydantic BaseSettings | ✅ Pydantic BaseSettings |
| Makefile Targets | setup, lint, test, dbt, atlas | ✅ All targets added |
| CI/CD Pattern | GitHub Actions + Docker | ✅ Docker E2E verification |

## 🎯 Key Architectural Decisions

### Why This Structure?

1. **Atlas for Ingestion** - Raw data schema is stable and centralized
   - Single source of truth in SQLAlchemy ORM
   - Automatic migration generation
   - Audit trail for schema changes

2. **dbt for Transformations** - Business logic lives closer to SQL
   - Transformations are testable and versioned
   - dbt handles incremental logic automatically
   - Easy to understand and modify for analysts

3. **Clear Separation** - Each tool owns one layer
   - Atlas: "How do we store raw data?"
   - dbt: "How do we transform raw data?"
   - Command pattern: "How do we access data?"

4. **Multi-Tenant Support** - All tables include `tenant_id`
   - Data isolation at database level
   - Prepared for multi-customer deployments
   - Matches BMCL's tenant architecture

## 🚀 How to Extend

### Adding a New Ingestion Table

1. Add ORM model to `src/models/sqlalchemy_models.py`
2. Run `make atlas-migrate-diff`
3. Review migration in `migrations/`
4. Run `make atlas-migrate-apply`

### Adding a New Preprocessed Model

1. Create `.sql` file in `dbt_transformations/models/preprocessed/`
2. Add data tests to `schema.yml`
3. Run `make dbt-run` and `make dbt-test`
4. Push to version control

### Adding Business Logic in Calculations

1. Create `.sql` file in `dbt_transformations/models/calculations/`
2. Write formulas in SQL (matching Python implementations)
3. Add unit tests in `dbt_transformations/tests/`
4. Document assumptions in model header comments

## 🔧 Maintenance & Operations

### Regular Operations

```bash
# Development
make setup              # One-time environment setup
make test              # Run Python tests
make lint && make format  # Code quality
make dbt-lint && make dbt-format  # dbt quality

# Schema changes
make atlas-migrate-diff   # After ORM model updates
make atlas-migrate-apply  # Apply pending migrations

# dbt operations
make dbt-run            # Run all models
make dbt-test           # Run all tests

# E2E verification
make kafka-e2e          # Full pipeline test
make ci-test-docker     # Clean Docker test
```

### Adding New Dependencies

```bash
poetry add <package>           # Add to main dependencies
poetry add -G dev <package>    # Add to dev dependencies
poetry lock                    # Update lockfile
git add poetry.lock            # Commit lock
```

## ✨ BMCL Best Practices Implemented

1. ✅ **Infrastructure as Code** - Migrations in version control
2. ✅ **Schema as Python** - ORM models are single source of truth
3. ✅ **Separation of Concerns** - Clear boundaries between layers
4. ✅ **Testability** - Dbt tests + unit tests + integration tests
5. ✅ **Observability** - Command history tracking in DBInterface
6. ✅ **Reproducibility** - Poetry lock + Docker Compose
7. ✅ **Documentation** - Inline + markdown files + code comments
8. ✅ **Governance** - Clear ownership model for tables

## 📝 Next Steps

1. **Monitor Atlas migrations** - Review diffs before applying
2. **Add dbt tests** - Write unit tests for new calculations
3. **Expand macros** - Add domain-specific macros as needed
4. **Production deployment** - Use `atlas.hcl` prod environment
5. **CI/CD integration** - Add GitHub Actions for automated testing

---

**Last Updated:** 2026-06-23
**Alignment Status:** ✅ BMCL-Compliant
**Architecture Reference:** See `TABLE_GOVERNANCE.md` for detailed governance model
