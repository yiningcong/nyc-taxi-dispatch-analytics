"""Tenant manager utility for Workflow 2 trigger DAGs.

Trigger DAG determines tenant list, then maps downstream runs.

Important: keep imports lazy so DAG parsing does not require all app dependencies
inside a lightweight Airflow-only environment.
"""

import os
from typing import List


class TenantManager:
    """Get tenant IDs from ingestion data."""

    @staticmethod
    def get_all_tenants() -> List[str]:
        """Return all distinct tenant IDs from ingestion tables.

        Returns:
            Sorted list of tenant UUID strings.
        """
        try:
            # Lazy imports to avoid hard dependency at DAG parse time.
            from sqlalchemy import text
            from src.db_interface.interface import DBInterface

            db = DBInterface.from_settings()
            session = db.SessionLocal()
            try:
                # raw_buildings is the most reliable canonical source for active tenants.
                rows = (
                    session.execute(
                        text(
                            """
                            SELECT DISTINCT tenant_id::text AS tenant_id
                            FROM ingestion.raw_buildings
                            WHERE tenant_id IS NOT NULL
                              AND is_deleted = FALSE
                            ORDER BY tenant_id
                            """
                        )
                    )
                    .mappings()
                    .all()
                )
                return [row["tenant_id"] for row in rows]
            finally:
                session.close()
                db.close()
        except Exception:
            # Fallback for lightweight Airflow environments:
            # provide tenant IDs via env var WORKFLOW2_TENANTS="uuid1,uuid2"
            env_tenants = os.getenv("WORKFLOW2_TENANTS", "")
            return [
                tenant.strip() for tenant in env_tenants.split(",") if tenant.strip()
            ]

    @staticmethod
    def parse_tenants_param(tenants_param: str | None) -> List[str]:
        """Parse comma-separated tenant IDs from DAG params."""
        if not tenants_param:
            return []
        return [tenant.strip() for tenant in tenants_param.split(",") if tenant.strip()]
