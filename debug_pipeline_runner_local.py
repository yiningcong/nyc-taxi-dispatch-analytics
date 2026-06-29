"""
Debug pipeline runner: reads from LOCAL database and writes to LOCAL database.

The @run_with_io decorator uses a single db_interface for both reading and writing,
so we pass the local_db for both read and write operations.

PIPELINES_TO_RUN is a list of (pipeline_function, output_entity_name) tuples.
The output_entity_name is the ORM class name (CamelCase) used by bulk_write,
e.g. "GHGEmissions", "WeatherNormalizedConsumption", "OpmMonthly".

Usage:
    1. Uncomment the pipelines you want in PIPELINES_TO_RUN
    2. Set TENANT_ID and PIPELINE_TYPE
    3. Run: python local_testing/debug_pipeline_runner_local.py
"""

import sys
import time

from local_testing.db_factory import create_local_db_interface
from sustain_calculations_v2.src.const import PipelineTypeEnum
from sustain_calculations_v2.src.db_interface.interface import DBInterface

# from sustain_calculations_v2.src.rap.building_energy_kpi_calculation import run as building_energy_kpi_run
# from sustain_calculations_v2.src.building_energy_source.building_energy_source import run as building_energy_source_run
# from sustain_calculations_v2.src.audit_run.audit_run_pipeline import run as audit_run
# ── Pipeline imports (uncomment the ones you need) ───────────────────────────
# from sustain_calculations_v2.src.opm_reported.opm_reported import run as opm_reported_run
# from sustain_calculations_v2.src.retrofit.run_retrofit_compound_pipeline import run_retrofit_compound

# from sustain_calculations_v2.src.opm_vac_norm_denorm.opm_vacancy_norm_denorm import run_normalized as opm_vac_norm_run
# from sustain_calculations_v2.src.opm_vac_norm_denorm.opm_vacancy_norm_denorm import run_denormalized as opm_vac_denorm_run
# from sustain_calculations_v2.src.plausibility_checks.plausibility_checks import run as plausibility_checks_run
# from sustain_calculations_v2.src.dge.dge_pipeline import run as dge_run
# from sustain_calculations_v2.src.weather_norm.weather_normalization import run as weather_norm_run
from uuid import UUID

# ─────────────────────────────────────────────────────────────────────────────

# ── Configuration ─────────────────────────────────────────────────────────────
TENANT_ID = UUID("11b3cf23-33ef-4606-925d-73784675329e")

# Set to PipelineTypeEnum.RSC when running the RSC branch, PipelineTypeEnum.OPM for legacy OPM.
PIPELINE_TYPE: str = PipelineTypeEnum.OPM

WRITE_OUTPUT = True  # Set to False to dry-run without writing to LOCAL

# Each entry: (pipeline_function, output_entity_name)
# output_entity_name is the ORM CamelCase class name passed to bulk_write.
PIPELINES_TO_RUN: list[tuple] = [
    # (opm_reported_run,          "OpmReported"),
    # (rsc_monthly_run,             "OpmMonthly"),
    # (opm_vac_norm_run,          "OpmVacancyNormalized"),
    # (plausibility_checks_run,   "OpmPlausibility"),
    # (dge_run,                   "OpmDataGapEstimation"),
    # (weather_norm_run,          "OpmWeatherNormalized"),
    # (opm_vac_denorm_run,        "OpmVacancyDenormalized"),
    # (projection_run, "OpmProjectionRetrofitCompound"),
    # (run_retrofit_compound,     "OpmRetrofitCompound"),
    # (building_energy_source_run,"BuildingEnergySource"),
    # (ghg_emission_run,          "GhgEmission"),
    # (ghg_projection_run, "GhgProjectionRetrofitCompound"),
    # (absolute_energy_run, "AbsoluteEnergy"),
    # (absolute_ghg_run, "AbsoluteGhg"),
    # (excess_emissions_run, "ExcessEmissions"),
    # (stranding_run, "Stranding"),
    # (building_energy_kpi_run,   "BuildingEnergyKpi"),
    # (audit_run,                 "AuditRun"),
]
# ─────────────────────────────────────────────────────────────────────────────


def _print_connection_info(db_interface: DBInterface, label: str) -> None:
    url = db_interface.db_connection.engine.url
    print(f"  {'─' * 44}")
    print(f"  {label}")
    print(f"    Host     : {url.host}:{url.port}")
    print(f"    Database : {url.database}")
    print(f"    User     : {url.username}")
    print(f"  {'─' * 44}")


if __name__ == "__main__":
    print("\n" + "=" * 50)
    print("  DEBUG PIPELINE RUNNER (LOCAL → LOCAL)")
    print("=" * 50)

    if not PIPELINES_TO_RUN:
        print(
            "\n⚠  No pipelines configured. Uncomment entries in PIPELINES_TO_RUN and try again."
        )
        sys.exit(0)

    # ── Connect to LOCAL ──────────────────────────────────────────────────────
    print("\n[1/2] Connecting to LOCAL database...")
    try:
        local_db = create_local_db_interface()
        _print_connection_info(
            local_db, "LOCAL — reads and writes go here  [local.env]"
        )
        print("  ✅ LOCAL connection OK")
    except Exception as e:
        print(f"  ❌ Failed to connect to LOCAL database: {e}")
        sys.exit(1)

    # ── Confirm ───────────────────────────────────────────────────────────────
    print(
        f"\n[2/2] Ready to run {len(PIPELINES_TO_RUN)} pipeline(s) for tenant {TENANT_ID}"
    )
    print(f"      Pipeline type: {PIPELINE_TYPE}")
    print(f"      Write output : {WRITE_OUTPUT}")
    print("\n  Queued pipelines:")
    for i, (pipeline, entity) in enumerate(PIPELINES_TO_RUN, 1):
        print(
            f"    {i}. {pipeline.__module__.split('.')[-1]}.{pipeline.__name__}  →  {entity}"
        )

    print()
    confirm = input("Proceed? (y/n): ").strip().lower()
    if confirm != "y":
        print("Aborted.")
        local_db.db_connection.dispose()
        sys.exit(0)

    # ── Run ───────────────────────────────────────────────────────────────────
    print("\n" + "=" * 50)
    print("  RUNNING PIPELINES")
    print("=" * 50)

    total_start = time.time()

    for pipeline, output_entity in PIPELINES_TO_RUN:
        pipeline_label = f"{pipeline.__module__.split('.')[-1]}.{pipeline.__name__}"
        print(f"\n▶  {pipeline_label}")
        t0 = time.time()
        try:
            # Step 1: read from LOCAL, compute result
            print(
                f"   Reading from LOCAL  ({local_db.db_connection.engine.url.host})..."
            )
            result = pipeline(
                db_interface=local_db,
                tenant_id=TENANT_ID,
                write_output=False,
                pipeline_type=PIPELINE_TYPE,
            )

            if WRITE_OUTPUT:
                if isinstance(result, tuple):
                    for df in result:
                        print(
                            f"   Writing {len(df)} records to LOCAL → {output_entity}"
                        )
                        local_db.bulk_write(
                            entity_name=output_entity, data=df, tenant_id=TENANT_ID
                        )
                else:
                    print(
                        f"   Writing {len(result)} records to LOCAL → {output_entity}"
                        f"  ({local_db.db_connection.engine.url.host})..."
                    )
                    local_db.bulk_write(
                        entity_name=output_entity, data=result, tenant_id=TENANT_ID
                    )
            else:
                record_count = (
                    sum(len(df) for df in result)
                    if isinstance(result, tuple)
                    else len(result)
                )
                print(f"   Dry-run: {record_count} records computed (not written)")

            elapsed = time.time() - t0
            print(f"   ✅ Done  ({elapsed:.2f}s)")
        except Exception as e:
            print(f"   ❌ Failed: {e}")

    # ── Cleanup ───────────────────────────────────────────────────────────────
    total_elapsed = time.time() - total_start
    print("\n" + "=" * 50)
    local_db.db_connection.dispose()
    print(f"  Done. Total time: {total_elapsed:.2f}s")
    print("=" * 50 + "\n")
