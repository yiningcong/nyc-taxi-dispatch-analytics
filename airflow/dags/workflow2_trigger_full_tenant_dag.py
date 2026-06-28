"""Workflow 2 full-tenant trigger DAG.

1) Determine tenants (explicit param or auto-discovery)
2) Trigger medallion preprocessing/enrichment per tenant
3) Trigger batch analytics per tenant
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
except ImportError:
    dag = import_module("airflow.decorators").dag
    task = import_module("airflow.decorators").task
    Param = import_module("airflow.models.param").Param
    get_current_context = import_module("airflow.operators.python").get_current_context

try:
    TriggerDagRunOperator = import_module(
        "airflow.providers.standard.operators.trigger_dagrun"
    ).TriggerDagRunOperator
except ImportError:
    TriggerDagRunOperator = import_module(
        "airflow.operators.trigger_dagrun"
    ).TriggerDagRunOperator

try:
    from util.tenant_manager import TenantManager
except ImportError:
    TenantManager = import_module("airflow.dags.util.tenant_manager").TenantManager

DAG_ID = "workflow2-trigger-full-tenant"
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
    tags=["workflow-2", "trigger", "full-tenant"],
    params={
        "write_output": Param(True, type="boolean", description="Write outputs to DB"),
    },
)
def trigger_full_tenant_workflow2():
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

    _ = cast(Any, run_conf) >> trigger_medallion >> trigger_batch


trigger_full_tenant_workflow2()
