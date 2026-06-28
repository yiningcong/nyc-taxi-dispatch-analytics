"""DAG utility helpers for Airflow workflow orchestration.

这个文件是一个“Kubernetes 任务启动器”的工厂，
它帮你把运行一个 Python 管道函数包装成一个 Airflow 任务，
这个任务会在 Kubernetes 集群里启动一个 Pod 来执行你指定的函数。

Provides:
- get_base_arguments(): standard params passed to pipeline tasks
- get_pipeline_task(): factory returning KubernetesPodOperator-backed tasks
"""

import os
import sys
from importlib import import_module
from pathlib import Path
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
        Dict with write_output pulled from DAG params.
        Note: Values are Jinja2 templates rendered by Airflow at runtime.
    """
    return {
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
        Callable that accepts write_output and returns an operator
    """
    # Detect if running in Kubernetes environment
    in_cluster = os.environ.get("AIRFLOW_K8S_IN_CLUSTER", "false").lower() == "true"
    is_local = ENV == "dev" or not in_cluster

    def create_operator(write_output: bool) -> Any:
        """Factory function to create the appropriate operator based on environment."""
        if is_local:
            # Local execution: use PythonOperator to call pipeline function directly
            def run_pipeline(**context) -> Any:
                # Ensure local Airflow task runtime can import project modules (e.g., src.*).
                project_root = Path(__file__).resolve().parents[3]
                if str(project_root) not in sys.path:
                    sys.path.insert(0, str(project_root))

                # Import the pipeline function dynamically
                from src.db_interface.interface import DBInterface
                from src.config.settings import settings

                # Get actual values from task context (Airflow renders templates here)
                dag_run = context.get("dag_run")
                params = context.get("params") or {}

                def _parse_bool(value: Any) -> bool:
                    if isinstance(value, bool):
                        return value
                    if isinstance(value, str):
                        return value.strip().lower() in {"1", "true", "yes", "y", "on"}
                    return bool(value)

                if dag_run and dag_run.conf:
                    actual_write_output = _parse_bool(
                        dag_run.conf.get("write_output", False)
                    )
                else:
                    actual_write_output = _parse_bool(
                        params.get("write_output", write_output)
                    )

                module = import_module(pipeline_module)
                func = getattr(module, pipeline_func)

                # Create DB interface for the pipeline
                db_interface = DBInterface(settings.database.connection_url)

                # Call the function with db_interface and write_output
                # The @run_with_io decorator will detect this is Database I/O mode
                return func(
                    db_interface=db_interface,
                    write_output=actual_write_output,
                )

            return PythonOperator(
                task_id=task_id,
                python_callable=run_pipeline,
                do_xcom_push=False,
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

            namespace = os.environ.get(
                "AIRFLOW_K8S_NAMESPACE", "nyc-taxi-dispatch-analytics"
            )
            image = os.environ.get(
                "AIRFLOW_PIPELINE_IMAGE", "nyc-taxi-dispatch-analytics:latest"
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
