"""Tenant manager utility for Workflow 2 trigger DAGs.

Trigger DAG determines tenant list, then maps downstream runs.

Important: keep imports lazy so DAG parsing does not require all app dependencies
inside a lightweight Airflow-only environment.
"""

import os
from typing import List


class TenantManager:
    """Get tenant IDs from ingestion data."""

    DEFAULT_TENANT_ID = os.getenv(
        "WORKFLOW2_DEFAULT_TENANT_ID", "00000000-0000-0000-0000-000000000001"
    )

    @staticmethod
    def get_all_tenants() -> List[str]:
        """Return a single default run token (single-operator system)."""
        return [TenantManager.DEFAULT_TENANT_ID]

    @staticmethod
    def parse_tenants_param(tenants_param: str | None) -> List[str]:
        """Parse comma-separated tenant IDs from DAG params."""
        if not tenants_param:
            return []
        return [tenant.strip() for tenant in tenants_param.split(",") if tenant.strip()]
