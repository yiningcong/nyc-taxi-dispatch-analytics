"""Medallion ETL DAG — Workflow 2 (Dispatch Analytics Pipeline).

Three-layer pipeline per tenant optimized for vehicle dispatch analytics:
  Preprocessing (taxi trips + dispatch requests in parallel)
      → Enrichment Stage 1 (demand heatmap foundation features)
          → Enrichment Stage 2a (supply-demand imbalance analysis)  ┐ parallel
          → Enrichment Stage 2b (driver earnings opportunity ranking)   ┘

Outputs three quantifiable business objectives:
  1. ZoneHotspot — hourly/zonal order density with supply-demand gaps
  2. DispatchDemandForecast — real-time imbalance index for dashboards
  3. DriverShiftAssignment — ranked driver earnings opportunities

Triggered externally per tenant (schedule=None).
Passes write_output via Airflow Params.
Uses get_pipeline_task() factory for consistent task creation.
"""

import os
from datetime import datetime, timedelta
from importlib import import_module
from typing import TYPE_CHECKING, Any, cast

try:
    from airflow.sdk import DAG, Param
    from airflow.providers.standard.operators.empty import EmptyOperator
except ImportError:
    DAG = import_module("airflow.models.dag").DAG
    Param = import_module("airflow.models.param").Param
    EmptyOperator = import_module("airflow.operators.empty").EmptyOperator

try:
    from util.general import get_base_arguments, get_pipeline_task
except ModuleNotFoundError:
    get_base_arguments = import_module("airflow.dags.util.general").get_base_arguments
    get_pipeline_task = import_module("airflow.dags.util.general").get_pipeline_task

if TYPE_CHECKING:
    try:
        from airflow.sdk.definitions.param import ParamsDict
    except ImportError:
        ParamsDict = dict[str, Any]

DAG_ID = "medallion_dispatch_etl_pipeline"
ENV = os.environ.get("ENV", "dev")

default_args = {
    "owner": "dispatch-analytics-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

dag_params = cast(
    dict[str, Any],
    {
        "write_output": Param(True, description="If False, runs in dry-run mode"),
    },
)

with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule=None,  # Triggered externally per tenant
    catchup=False,
    max_active_runs=5,
    params=cast(Any, dag_params),
    tags=["medallion", "etl", "dispatch", "incremental", "workflow-2"],
) as dag:
    args = get_base_arguments()
    write_output = cast(bool, args["write_output"])

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # ============================================================================
    # LAYER 1: PREPROCESSING (Medallion staging layer)
    # ============================================================================
    # Preprocessing runs in parallel to normalize and validate raw dispatch data
    # (taxi trips and dispatch requests) before enrichment analysis

    preprocess_taxi_trips = get_pipeline_task(
        task_id="preprocess_taxi_trips",
        pipeline_module="src.preprocessing.preprocessing",
        pipeline_func="preprocess_trips_pipeline",
    )(write_output)

    preprocess_dispatch_requests = get_pipeline_task(
        task_id="preprocess_dispatch_requests",
        pipeline_module="src.preprocessing.preprocessing",
        pipeline_func="preprocess_dispatch_requests_pipeline",
    )(write_output)

    # ============================================================================
    # LAYER 2: ENRICHMENT STAGE 1 (Foundation features)
    # ============================================================================
    # Stage 1 produces base demand heatmap features (hourly/zonal density)
    # Requires both preprocessing tasks to complete

    stage1_demand_heatmap = get_pipeline_task(
        task_id="enrichment_stage1_demand_heatmap",
        pipeline_module="src.enrichment.enrichment",
        pipeline_func="run_stage1_demand_heatmap_pipeline",
    )(write_output)

    # ============================================================================
    # LAYER 3: ENRICHMENT STAGE 2 (Parallel derived features)
    # ============================================================================
    # Stage 2a: Supply-Demand Imbalance Alerts
    # Analyzes supply-demand gaps per zone for real-time dashboard feed

    stage2a_supply_demand_imbalance = get_pipeline_task(
        task_id="enrichment_stage2a_supply_demand_imbalance",
        pipeline_module="src.enrichment.enrichment",
        pipeline_func="run_stage2_supply_demand_imbalance_pipeline",
    )(write_output)

    # Stage 2b: Driver Earnings Opportunity Ranking
    # Ranks driver shift assignments by expected earnings potential

    stage2b_driver_earnings_ranking = get_pipeline_task(
        task_id="enrichment_stage2b_driver_earnings_ranking",
        pipeline_module="src.enrichment.enrichment",
        pipeline_func="run_stage2_driver_earnings_pipeline",
    )(write_output)

    # ============================================================================
    # DEPENDENCY CHAIN
    # ============================================================================
    # start → preprocessing (parallel) → stage1 → stage2 (parallel) → end
    _ = (
        start
        >> [preprocess_taxi_trips, preprocess_dispatch_requests]
        >> stage1_demand_heatmap
        >> [stage2a_supply_demand_imbalance, stage2b_driver_earnings_ranking]
        >> end
    )
