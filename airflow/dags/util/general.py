"""DAG utility helpers for Airflow workflow orchestration.

这个文件是一个“Kubernetes 任务启动器”的工厂，
它帮你把运行一个 Python 管道函数包装成一个 Airflow 任务，
这个任务会在 Kubernetes 集群里启动一个 Pod 来执行你指定的函数。

Provides:
- get_base_arguments(): standard params passed to pipeline tasks
- get_pipeline_task(): factory returning KubernetesPodOperator-backed tasks
"""

import os
from importlib import import_module
from typing import Callable, Any

# Import PythonOperator with proper fallback for different Airflow versions
try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator  # type: ignore

ENV = os.environ.get("ENV", "dev")


def get_base_arguments() -> dict[str, str]:
    """Standard arguments passed to every pipeline task via Airflow Params.

    Returns:
        Dict with tenant_id and write_output pulled from DAG params.
        Note: Values are Jinja2 templates rendered by Airflow at runtime.
    """
    return {
        # Prefer dag_run.conf values (from UI/API/TriggerDagRunOperator),
        # then fall back to static DAG params.
        "tenant_id": "{{ dag_run.conf.get('tenant_id', params.tenant_id) }}",
        "write_output": "{{ dag_run.conf.get('write_output', params.write_output) }}",
    }


def get_pipeline_task(
    task_id: str, pipeline_module: str, pipeline_func: str
) -> Callable[[str, bool], Any]:
    """Create a task operator for a pipeline function.

    In local dev environments (ENV=dev), uses PythonOperator.
    In Kubernetes environments, uses KubernetesPodOperator.

    Args:
        task_id: Airflow task ID
        pipeline_module: Dotted module path (e.g., "src.batch_analytics")
        pipeline_func: Function name in the module (e.g., "run_energy_audit_pipeline")

    Returns:
        Callable that accepts tenant_id/write_output and returns an operator
    """
    # Detect if running in Kubernetes environment
    in_cluster = os.environ.get("AIRFLOW_K8S_IN_CLUSTER", "false").lower() == "true"
    is_local = ENV == "dev" or not in_cluster

    def create_operator(tenant_id: str, write_output: bool) -> Any:
        """Factory function to create the appropriate operator based on environment."""
        if is_local:
            # Local execution: use PythonOperator to call pipeline function directly
            def run_pipeline(**context) -> Any:
                # Import the pipeline function dynamically
                from src.db_interface.interface import DBInterface
                from src.config.settings import settings
                from uuid import UUID

                # Get actual values from task context (Airflow renders templates here)

                # Extract tenant_id and write_output from the DAG run config
                dag_run = context.get("dag_run")
                if dag_run and dag_run.conf:
                    actual_tenant_id = dag_run.conf.get("tenant_id", "")
                    actual_write_output = dag_run.conf.get("write_output", False)
                else:
                    # Fallback if no config provided
                    actual_tenant_id = tenant_id
                    actual_write_output = write_output

                module = import_module(pipeline_module)
                func = getattr(module, pipeline_func)

                # Create DB interface for the pipeline
                db_interface = DBInterface(settings.database.connection_url)

                # Call the function with db_interface, tenant_id, and write_output
                # The @run_with_io decorator will detect this is Database I/O mode
                return func(
                    db_interface=db_interface,
                    tenant_id=(
                        UUID(actual_tenant_id)
                        if isinstance(actual_tenant_id, str)
                        else actual_tenant_id
                    ),
                    write_output=actual_write_output,
                )

            return PythonOperator(
                task_id=task_id,
                python_callable=run_pipeline,
            )
        else:
            # Kubernetes execution: use KubernetesPodOperator
            try:
                KubernetesPodOperator = import_module(
                    "airflow.providers.cncf.kubernetes.operators.pod"
                ).KubernetesPodOperator
            except ImportError:
                KubernetesPodOperator = import_module(
                    "airflow.providers.cncf.kubernetes.operators.kubernetes_pod"
                ).KubernetesPodOperator

            namespace = os.environ.get("AIRFLOW_K8S_NAMESPACE", "energy-pipeline")
            image = os.environ.get(
                "AIRFLOW_PIPELINE_IMAGE", "energy-data-pipeline-consumer:latest"
            )
            kube_config = os.environ.get(
                "KUBECONFIG", os.path.expanduser("~/.kube/config")
            )
            image_pull_policy = os.environ.get(
                "AIRFLOW_PIPELINE_IMAGE_PULL_POLICY", "IfNotPresent"
            )

            return KubernetesPodOperator(
                task_id=task_id,
                name=task_id.replace("_", "-"),
                namespace=namespace,
                image=image,
                image_pull_policy=image_pull_policy,
                cmds=["python", "scripts/run_pipeline_task.py"],
                arguments=[
                    "--pipeline-module",
                    pipeline_module,
                    "--pipeline-func",
                    pipeline_func,
                    "--tenant-id",
                    tenant_id,
                    "--write-output",
                    str(write_output).lower(),
                ],
                env_vars={
                    "PYTHONPATH": "/app:/app/src",
                    "DB_HOST": "host.docker.internal",
                },
                get_logs=True,
                is_delete_operator_pod=True,
                in_cluster=in_cluster,
                config_file=None if in_cluster else kube_config,
            )

    return create_operator
