"""Workflow 2 trigger DAG.

1) Trigger medallion preprocessing/enrichment
2) Trigger batch analytics
"""

from datetime import datetime, timedelta
from importlib import import_module
from typing import Any, cast

try:
    airflow_sdk = import_module("airflow.sdk")
    Param = airflow_sdk.Param
    dag = airflow_sdk.dag
    task = airflow_sdk.task
    get_current_context = airflow_sdk.get_current_context
    EmptyOperator = import_module(
        "airflow.providers.standard.operators.empty"
    ).EmptyOperator
except ImportError:
    dag = import_module("airflow.decorators").dag
    task = import_module("airflow.decorators").task
    Param = import_module("airflow.models.param").Param
    get_current_context = import_module("airflow.operators.python").get_current_context
    EmptyOperator = import_module("airflow.operators.empty").EmptyOperator

try:
    TriggerDagRunOperator = import_module(
        "airflow.providers.standard.operators.trigger_dagrun"
    ).TriggerDagRunOperator
except ImportError:
    TriggerDagRunOperator = import_module(
        "airflow.operators.trigger_dagrun"
    ).TriggerDagRunOperator


DAG_ID = "workflow2-trigger-full"
MEDALLION_DAG_ID = "medallion_dispatch_etl_pipeline"
BATCH_DAG_ID = "dispatch_batch_analytics"

default_args = {
    "start_date": datetime(2024, 1, 1, 0, 0, 0),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _get_params() -> dict[str, Any]:
    return cast(dict[str, Any], get_current_context().get("params") or {})


@dag(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["workflow-2", "trigger"],
    params={
        "write_output": Param(True, type="boolean", description="Write outputs to DB"),
    },
)
def trigger_workflow2():
    """Generates an Airflow execution flow that dynamically orchestrates down-stream pipeline DAGs.

    This function builds a runtime configuration dictionary from DAG execution parameters,
    triggers the two pipelines subsequently.
    """
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    @task
    def build_run_conf() -> dict:
        """Build the run configuration for the DAGs."""
        write_output = bool(_get_params().get("write_output", True))
        return {"write_output": write_output}

    run_conf = build_run_conf()

    trigger_medallion = TriggerDagRunOperator(
        task_id="trigger_medallion",
        trigger_dag_id=MEDALLION_DAG_ID,
        conf=run_conf,
        wait_for_completion=True,
        reset_dag_run=True,
        deferrable=True,
        poke_interval=30,
    )

    trigger_batch = TriggerDagRunOperator(
        task_id="trigger_batch",
        trigger_dag_id=BATCH_DAG_ID,
        conf=run_conf,
        wait_for_completion=False,
        reset_dag_run=True,
        deferrable=False,
    )

    _ = start >> run_conf >> trigger_medallion >> trigger_batch >> end


trigger_workflow2()
