"""Workflow 2 incremental trigger DAG.

Incremental orchestration:
- Scheduled frequent trigger
- Determine impacted tenants (manual param for now)
- Trigger medallion then batch for impacted tenants only
"""

from datetime import datetime, timedelta
from importlib import import_module
from typing import Any, cast

try:
    from airflow.sdk import Param, dag, task, get_current_context
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.providers.standard.operators.trigger_dagrun import (
        TriggerDagRunOperator,
    )
except ImportError:
    dag = import_module("airflow.decorators").dag
    task = import_module("airflow.decorators").task
    Param = import_module("airflow.models.param").Param
    EmptyOperator = import_module("airflow.operators.empty").EmptyOperator
    get_current_context = import_module("airflow.operators.python").get_current_context
    TriggerDagRunOperator = import_module(
        "airflow.operators.trigger_dagrun"
    ).TriggerDagRunOperator

try:
    from util.tenant_manager import TenantManager
except ImportError:
    TenantManager = import_module("airflow.dags.util.tenant_manager").TenantManager

DAG_ID = "workflow2-trigger-incremental"
MEDALLION_DAG_ID = "medallion_dispatch_etl_pipeline"
BATCH_DAG_ID = "dispatch_batch_analytics"

default_args = {
    "start_date": datetime(2024, 1, 1, 0, 0, 0),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _get_params() -> dict[str, Any]:
    """Get the DAG run parameters from the Airflow context."""
    return cast(dict[str, Any], get_current_context().get("params") or {})


@dag(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["workflow-2", "trigger", "incremental"],
    params={
        "write_output": Param(True, type="boolean", description="Write outputs to DB"),
        "force_run": Param(
            False,
            type="boolean",
            description="Force a run even when no recent changes detected.",
        ),
    },
)
def trigger_incremental_workflow2():
    """Trigger DAG for Workflow 2 incremental runs."""
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    @task.branch
    def branch_has_changes() -> str:
        """Determine if there are changes that require a run."""
        force = bool(_get_params().get("force_run", False))
        if force:
            return "prepare_configs"
        # Default: always run (single-operator system, no tenant discovery needed)
        return "prepare_configs"

    @task(task_id="prepare_configs")
    def prepare_configs() -> dict:
        """Prepare the run configuration for the DAGs."""
        write_output = bool(_get_params().get("write_output", True))
        return {"write_output": write_output}

    no_changes = EmptyOperator(task_id="no_changes")

    branch = branch_has_changes()
    run_conf = prepare_configs()

    trigger_medallion = TriggerDagRunOperator(
        task_id="trigger_incremental_medallion",
        trigger_dag_id=MEDALLION_DAG_ID,
        conf=run_conf,
        wait_for_completion=True,
        reset_dag_run=True,
        deferrable=True,
        poke_interval=30,
    )

    trigger_batch = TriggerDagRunOperator(
        task_id="trigger_incremental_batch",
        trigger_dag_id=BATCH_DAG_ID,
        conf=run_conf,
        wait_for_completion=False,
        reset_dag_run=True,
        deferrable=False,
    )

    _ = start >> branch
    _ = branch >> cast(Any, run_conf) >> trigger_medallion >> trigger_batch >> end
    _ = branch >> no_changes >> end


trigger_incremental_workflow2()
