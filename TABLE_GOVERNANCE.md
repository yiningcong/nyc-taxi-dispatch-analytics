# NYC Taxi Dispatch - Table Governance & Management Strategy

This document explains how tables are created, versioned, and managed in the NYC taxi dispatch repo. The pattern is separating table ownership between Atlas (for non-dbt tables) and dbt (for transformation models).

## Architecture Overview: Three-Layer Medallion Pattern

```
Ingestion Layer (Atlas-managed)
    ↓
Preprocessed Layer (dbt-managed)
    ↓
Calculations/Dispatch Layer (dbt-managed)
```

---

## Table Ownership Model

### 1. **Ingestion Layer** → Atlas-Managed (SQLAlchemy ORM + Migrations)

**Tables:** `raw_taxi_trips`, `raw_vehicles`, `raw_drivers`, `ride_requests`, `raw_dispatch_zones`

**Location:**
- ORM Definitions: `src/models/sqlalchemy_models.py`
- Migrations: `migrations/*.sql`

**Management:**
- All ingestion tables are defined as SQLAlchemy ORM models in `sqlalchemy_models.py`
- Atlas introspects the ORM models and generates migrations in `migrations/` folder
- Migrations are version-controlled SQL files with timestamps
- When you modify an ORM model, run `atlas migrate diff` to generate the migration
- **dbt does not touch these tables** — Atlas has full ownership

**Example ORM Model:**
```python
class TaxiTrip(Base):
    __tablename__ = "taxi_trip"
    __table_args__ = {"schema": "ingestion"}

    id = Column(UUID, primary_key=True, default=uuid.uuid4)
    trip_id = Column(String(255), nullable=False, unique=True)
    vehicle_id = Column(String(255), nullable=False)
    # ... more columns
    is_deleted = Column(Boolean, default=False, nullable=False)
    tenant_id = Column(UUID, nullable=False)
```

**Why SQLAlchemy + Atlas?**
- Python code owns the schema definition (DRY principle)
- No duplicate SQL definitions
- Auto-generates migrations from Python models

---

### 2. **Preprocessed Layer** → dbt-Managed

**Tables:** `prep_zone_activity`, `prep_zone_supply`

**Location:** `dbt_transformations/models/preprocessed/`

**Management:**
- Defined as `.sql` files in dbt, materialized as `incremental`
- Read from ingestion layer tables (via `{{ source() }}` references)
- Contain **aggregations and light transformations only** (no business logic)
- dbt handles full lifecycle: schema creation, updates, incremental logic
- **Atlas excludes these tables** via `exclude` list in `atlas.hcl`

**Example dbt Model:**
```sql
-- dbt_transformations/models/preprocessed/prep_zone_activity.sql
{{
  config(
    materialized='incremental',
    unique_key='zone_activity_key',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
  )
}}

SELECT
  {{ generate_surrogate_key(['zone_id', 'hour_of_day', 'day_of_week']) }} as zone_activity_key,
  zone_id,
  hour_of_day,
  day_of_week,
  COUNT(DISTINCT trip_id) as trip_count,
  -- ...
FROM {{ ref('stg_taxi_trips') }}
WHERE {{ apply_standard_filters() }}
  {% if execute and this.exists and 'latest_event_at' in adapter.get_columns_in_relation(this) | map(attribute='name') %}
    AND latest_event_at >= (SELECT MAX(generated_at) FROM {{ this }})
  {% endif %}
GROUP BY zone_id, hour_of_day, day_of_week
```

**Why dbt for this layer?**
- SQL transformations are version-controlled and testable
- Incremental logic ensures efficient pipeline runs
- Staging models reference raw data directly, preprocessed models build on staging
- Follows medallion architecture best practices

---

### 3. **Calculations/Dispatch Layer** → dbt-Managed

**Tables:** `zone_hotspot`, `dispatch_demand_forecast`, `driver_shift_assignment`

**Location:** `dbt_transformations/models/calculations/`

**Management:**
- Defined as `.sql` files in dbt, materialized as `incremental`
- Read from preprocessed layer (via `{{ ref() }}` references)
- Contain **business logic** (demand scoring, wait time prediction, driver ranking)
- All formulas encoded in SQL, matching Python implementations
- **Atlas excludes these tables** via `exclude` list in `atlas.hcl`

**Example dbt Model with Business Logic:**
```sql
-- dbt_transformations/models/calculations/zone_hotspot.sql
{{
  config(
    materialized='incremental',
    unique_key='hotspot_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
  )
}}

WITH zone_demand AS (
  SELECT
    zone_id,
    SUM(request_count) as total_demand,
    MAX(total_demand) OVER () as max_demand_overall
  FROM {{ ref('prep_zone_activity') }}
  WHERE {{ apply_standard_filters() }}
)

SELECT
  {{ generate_surrogate_key(['zone_id', 'hour_of_day', 'day_of_week']) }} as hotspot_id,
  zone_id,
  -- Business Logic: Demand Index [0-1 scale]
  ROUND(total_demand / max_demand_overall, 4) as demand_index,
  -- Business Logic: Supply Index
  ROUND(trip_count / GREATEST(request_count + 1, 1), 4) as supply_index,
  -- Business Logic: Gap Score (demand - supply)
  ROUND((total_demand / max_demand_overall) - (trip_count / GREATEST(request_count + 1, 1)), 4) as gap_score,
  -- Business Logic: Demand Level Classification
  CASE
    WHEN (total_demand / max_demand_overall) >= 0.8 THEN 3
    WHEN (total_demand / max_demand_overall) >= 0.5 THEN 2
    ELSE 1
  END as demand_level,
  CURRENT_TIMESTAMP as detected_at,
  CURRENT_TIMESTAMP as generated_at
FROM zone_demand
```

**Why dbt for business logic?**
- SQL is readable and auditable
- Easy to test with unit tests and data tests
- SQL formulas are identical between Python and dbt (no formula drift)
- Incremental updates are built-in
- Source control tracks all changes

---

## Atlas Configuration: Excluding dbt-Managed Tables

**File:** `atlas.hcl`

The key to this governance model is the **exclude list** in Atlas, which prevents Atlas from managing dbt tables:

```hcl
env "dev" {
  src = data.external_schema.sqlalchemy.url
  url = "postgres://..."

  # Exclude all dbt-managed tables from Atlas scope
  exclude = [
    "prep_zone_activity",
    "prep_zone_supply",
    "zone_hotspot",
    "dispatch_demand_forecast",
    "driver_shift_assignment",
  ]

  migration {
    dir = "file://migrations"
    exclude = [
      "prep_zone_activity",
      "prep_zone_supply",
      "zone_hotspot",
      "dispatch_demand_forecast",
      "driver_shift_assignment",
    ]
  }
}
```

**Why this matters:**
- Atlas only manages ingestion layer tables (via SQLAlchemy ORM)
- dbt manages preprocessed and calculations layers
- No conflicts between Atlas and dbt
- Clear separation of responsibilities

---

## Workflow: Adding a New Table

### To Add an Ingestion Table (Atlas-Managed):

1. **Define ORM Model** in `src/models/sqlalchemy_models.py`:
   ```python
   class NewIngestTable(Base):
       __tablename__ = "new_ingest_table"
       __table_args__ = {"schema": "ingestion"}

       id = Column(UUID, primary_key=True, default=uuid.uuid4)
       # ... columns
       tenant_id = Column(UUID, nullable=False)
   ```

2. **Generate Migration:**
   ```bash
   atlas migrate diff --env dev --var server=localhost
   ```

3. **Review Generated SQL** in `migrations/20260623XXXXXX_new_migration.sql`

4. **Apply Migration:**
   ```bash
   atlas migrate apply --env dev --var server=localhost
   ```

### To Add a Preprocessed Table (dbt-Managed):

1. **Create dbt Model** in `dbt_transformations/models/preprocessed/my_model.sql`:
   ```sql
   {{
     config(materialized='incremental', unique_key='id', incremental_strategy='merge')
   }}
   SELECT ... FROM {{ source('ingestion', 'raw_table') }}
   ```

2. **Add Data Tests** in `dbt_transformations/models/preprocessed/schema.yml`:
   ```yaml
   - name: my_model
     columns:
       - name: id
         tests: [not_null, unique]
   ```

3. **Run dbt:**
   ```bash
   cd dbt_transformations
   dbt run --select my_model
   dbt test --select my_model
   ```

4. **No migration needed** — dbt handles schema creation automatically

---

## Testing Strategy

### Ingestion Layer (Atlas):
- **Schema validation**: Run Atlas diff to ensure ORM→DB consistency
- **Data validation**: Kafka consumer tests verify data lands in ingestion tables

### Preprocessed Layer (dbt):
- **Data tests**: `not_null`, `unique`, `relationships` in schema.yml
- **Unit tests**: Mock data tests in `dbt_transformations/tests/`

### Calculations Layer (dbt):
- **Business logic tests**: Unit tests validate formulas
  - Example: `zone_hotspot_unit_test.yml` tests demand/supply scoring
  - Example: `dispatch_demand_forecasts_unit_test.yml` tests wait time formula
- **Integration tests**: Full pipeline runs verify end-to-end correctness

---

## Comparison with BMCL

| Aspect | BMCL | NYC Taxi |
|--------|------|---------|
| **Ingestion Tables** | SQLAlchemy ORM + Atlas migrations | ✅ Same pattern |
| **Preprocessed Tables** | dbt incremental models | ✅ Same pattern |
| **Calculations Tables** | dbt incremental models | ✅ Same pattern |
| **Migration Management** | Atlas with exclude list | ✅ Same pattern |
| **Schema Definition** | Python ORM (single source of truth) | ✅ Same pattern |
| **Testing** | dbt tests + unit tests | ✅ Same pattern |
| **Soft Delete Pattern** | `is_deleted` boolean + macros | ✅ Same pattern |

---

## Common Mistakes to Avoid

1. **Don't modify ingestion tables in dbt** — Atlas owns these, edits go in ORM models
2. **Don't create ingestion tables manually in SQL** — Use ORM + Atlas migrations
3. **Don't forget exclude list in atlas.hcl** — Prevents conflicts with dbt
4. **Don't skip dbt tests** — Ensure data quality in preprocessed/calculations layers
5. **Don't hardcode values in dbt** — Use `{{ var() }}` for configurable constants

---

## Directory Reference

```
nyc-taxi-dispatch-analytics/
├── src/
│   ├── models/
│   │   ├── sqlalchemy_models.py    # ← ORM models for ingestion layer
│   │   └── schemas.py
│   ├── db_interface/                # ← Command pattern for DB operations
│   └── config/
│       └── settings.py
├── dbt_transformations/
│   ├── models/
│   │   ├── staging/                 # ← Staging (views, minimal logic)
│   │   ├── preprocessed/            # ← Aggregations (dbt incremental)
│   │   └── calculations/            # ← Business logic (dbt incremental)
│   ├── macros/                      # ← Reusable SQL patterns
│   └── dbt_project.yml
├── migrations/                       # ← Atlas-generated SQL migrations
│   └── 20260623103000_*.sql
├── atlas.hcl                         # ← Atlas config (excludes dbt tables)
└── pyproject.toml
```

---

## Additional Resources

- **BMCL Pattern Docs**: See BMCL repo's copilot-instructions.md
- **dbt Best Practices**: https://docs.getdbt.com/guides/best-practices
- **Atlas Documentation**: https://atlasgo.io/docs/
- **SQLAlchemy ORM**: https://docs.sqlalchemy.org/orm/
