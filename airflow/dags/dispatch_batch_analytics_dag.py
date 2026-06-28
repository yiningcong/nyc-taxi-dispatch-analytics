"""Airflow DAG for dispatch analytics batch pipeline (Workflow 2).

Implements three quantifiable business objectives for vehicle dispatch optimization:
  1. Demand Heatmap Analysis — hourly/zonal order density and supply-demand gaps
  2. Supply-Demand Imbalance Alerts — real-time imbalance index for dashboards
  3. Driver Earnings Optimization — driver earnings potential ranking table

- One DAG run triggered externally (schedule=None)
- All three objectives run in parallel
- Tasks created via get_pipeline_task() factory
- Clean >> dependency chain
- Params-driven (no hardcoded tenant loops)
- schedule=None (triggered externally per tenant)
"""

import os
from datetime import datetime, timedelta
from importlib import import_module
from typing import Any, cast

try:
    airflow_sdk = import_module("airflow.sdk")
    DAG = airflow_sdk.DAG
    Param = airflow_sdk.Param
except ImportError:
    DAG = import_module("airflow.models.dag").DAG
    Param = import_module("airflow.models.param").Param

try:
    EmptyOperator = import_module(
        "airflow.providers.standard.operators.empty"
    ).EmptyOperator
except ImportError:
    EmptyOperator = import_module("airflow.operators.empty").EmptyOperator

try:
    from util.general import get_base_arguments, get_pipeline_task
except ModuleNotFoundError:
    get_base_arguments = import_module("airflow.dags.util.general").get_base_arguments
    get_pipeline_task = import_module("airflow.dags.util.general").get_pipeline_task

DAG_ID = "dispatch_batch_analytics"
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
        "write_output": Param(
            True, description="If False, runs in dry-run mode and writes no output"
        ),
    },
)


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule=None,  # Triggered externally per tenant (e.g. via TriggerDagRunOperator or API)
    catchup=False,
    max_active_runs=5,
    params=dag_params,
    tags=[
        "batch",
        "dispatch",
        "analytics",
        "workflow-2",
        "demand-heatmap",
        "supply-demand",
        "driver-earnings",
    ],
) as dag:
    args = get_base_arguments()
    # args values are Jinja2 templates; cast to expected types for operator calls
    write_output = cast(bool, args["write_output"])

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # Use get_pipeline_task() factory for consistent task creation
    # Note: get_pipeline_task() returns a factory function, must invoke with (write_output)

    # Objective 1: Demand Heatmap Analysis
    # Outputs hourly/zonal order density (ZoneHotspot table)
    demand_heatmap = get_pipeline_task(
        task_id="run_demand_heatmap_analysis",
        pipeline_module="src.batch_analytics.demand_heatmap",
        pipeline_func="run_demand_heatmap_pipeline",
    )(write_output)

    # Objective 2: Supply-Demand Imbalance Alerts
    # Outputs real-time imbalance index (DispatchDemandForecast table)
    supply_demand_imbalance = get_pipeline_task(
        task_id="run_supply_demand_imbalance_alerts",
        pipeline_module="src.batch_analytics.supply_demand_imbalance",
        pipeline_func="run_supply_demand_imbalance_pipeline",
    )(write_output)

    # Objective 3: Driver Earnings Optimization
    # Outputs ranked driver opportunities (DriverShiftAssignment table)
    driver_earnings_optimization = get_pipeline_task(
        task_id="run_driver_earnings_optimization",
        pipeline_module="src.batch_analytics.driver_earnings_optimization",
        pipeline_func="run_driver_earnings_optimization_pipeline",
    )(write_output)

    # start → [demand_heatmap, supply_demand_imbalance, driver_earnings_optimization] run in parallel → end
    _ = (
        start
        >> [demand_heatmap, supply_demand_imbalance, driver_earnings_optimization]
        >> end
    )
