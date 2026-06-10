"""Bulk data loading module using ThreadPoolExecutor.

Provides efficient parallel loading of large datasets from database
using thread pools.
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, Tuple
from uuid import UUID
import pandas as pd

from src.db_interface.interface import DBInterface
from src.utils.logging import logger


class BulkDataLoader:
    """Load multiple tables in parallel using ThreadPoolExecutor.

    enables efficient bulk operations
    by loading data concurrently before processing.

    Usage:
        loader = BulkDataLoader(db_interface, tenant_id, max_workers=5)
        data = loader.load_tables({
            "buildings": "RawBuilding",
            "addresses": "RawAddress",
            "meters": "RawMeterReading",
        })
        # data = {"buildings": df, "addresses": df, "meters": df}
    """

    def __init__(
        self,
        db_interface: DBInterface,
        tenant_id: UUID,
        max_workers: int = 5,
    ):
        """Initialize bulk loader.

        Args:
            db_interface: Database interface instance
            tenant_id: Tenant UUID to filter by
            max_workers: Number of concurrent threads (default 5)
        """
        self.db_interface = db_interface
        self.tenant_id = tenant_id
        self.max_workers = max_workers

    def load_tables(
        self,
        table_mapping: Dict[str, str],
    ) -> Dict[str, pd.DataFrame]:
        """Load multiple tables concurrently.

        Args:
            table_mapping: Dict of {output_key: entity_name}
            Example: {"buildings": "RawBuilding", "meters": "RawMeterReading"}

        Returns:
            Dict of {output_key: DataFrame} with loaded data

        Example:
            >>> loader = BulkDataLoader(db, tenant_id)
            >>> data = loader.load_tables({
            ...     "buildings": "RawBuilding",
            ...     "addresses": "RawAddress",
            ...     "meters": "RawMeterReading",
            ... })
            >>> buildings_df = data["buildings"]
        """
        results = {}
        futures = {}

        logger.info(
            f"Starting parallel load of {len(table_mapping)} tables",
            extra={"extra_fields": {"table_count": len(table_mapping)}},
        )

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            # Submit all load tasks
            for output_key, entity_name in table_mapping.items():
                # executor.submit: start executing already
                future = executor.submit(
                    self._load_table,
                    entity_name,
                    output_key,
                )
                futures[future] = (output_key, entity_name)

            # Collect results as they complete, block when any of the future is done
            # read from the completed futures
            for future in as_completed(futures):
                output_key, entity_name = futures[future]
                try:
                    df = future.result()
                    results[output_key] = df
                    logger.info(
                        f"Loaded {entity_name}: {len(df)} records",
                        extra={
                            "extra_fields": {
                                "entity": entity_name,
                                "record_count": len(df),
                            }
                        },
                    )
                except Exception as e:
                    logger.error(
                        f"Failed to load {entity_name}: {e}",
                        exc_info=True,
                    )
                    raise

        logger.info(
            f"Parallel load complete: {len(results)} tables",
            extra={"extra_fields": {"loaded_tables": len(results)}},
        )

        return results

    def _load_table(self, entity_name: str, output_key: str) -> pd.DataFrame:
        """Load single table (runs in thread).

        Args:
            entity_name: ORM entity name to load
            output_key: Key for logging

        Returns:
            Loaded DataFrame
        """
        try:
            df = self.db_interface.bulk_read(
                entity_name=entity_name,
                tenant_id=self.tenant_id,
            )
            return df
        except Exception as e:
            logger.error(
                f"Error loading {entity_name}: {e}",
                exc_info=True,
            )
            raise


class BulkDataWriter:
    """Write transformed DataFrames back to database efficiently.

    Handles bulk inserts/updates with proper error handling and logging.
    """

    def __init__(self, db_interface: DBInterface, tenant_id: UUID):
        """Initialize bulk writer.

        Args:
            db_interface: Database interface instance
            tenant_id: Tenant UUID for filtering
        """
        self.db_interface = db_interface
        self.tenant_id = tenant_id

    def write_table(
        self,
        df: pd.DataFrame,
        entity_name: str,
        description: str = None,
    ) -> int:
        """Write DataFrame to database.

        Args:
            df: DataFrame to write
            entity_name: Target entity/table name
            description: Optional description for logging

        Returns:
            Number of records written
        """
        if df is None or len(df) == 0:
            logger.warning(
                f"No data to write to {entity_name}",
                extra={"extra_fields": {"entity": entity_name}},
            )
            return 0

        try:
            self.db_interface.bulk_write(
                entity_name=entity_name,
                df=df,
                tenant_id=self.tenant_id,
            )
            record_count = len(df)
            desc = description or entity_name
            logger.info(
                f"Wrote {record_count} records to {desc}",
                extra={
                    "extra_fields": {
                        "entity": entity_name,
                        "record_count": record_count,
                    }
                },
            )
            return record_count
        except Exception as e:
            logger.error(
                f"Failed to write to {entity_name}: {e}",
                exc_info=True,
            )
            raise

    def write_tables(
        self,
        tables: Dict[str, Tuple[pd.DataFrame, str]],
    ) -> Dict[str, int]:
        """Write multiple tables.

        Args:
            tables: Dict of {entity_name: (df, description)}
                   Example: {"EnergyAuditResults": (df, "Energy audits")}

        Returns:
            Dict of {entity_name: record_count}
        """
        results = {}
        for entity_name, (df, description) in tables.items():
            count = self.write_table(df, entity_name, description)
            results[entity_name] = count
        return results
