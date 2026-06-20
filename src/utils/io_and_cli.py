"""
This module provides the @run_with_io decorator that enables flexible invocation:
1. Database I/O Full Tenant - Bulk operations loading all tenant data
2. Direct Mode - Accept DataFrames directly for testing
3. CLI Mode - Run from command line with argument parsing

"""

import argparse
import sys
from typing import Callable, Dict, Optional
from uuid import UUID
import pandas as pd
from functools import wraps

from src.utils.logging import logger


class RunWithIOConfig:
    """Configuration for @run_with_io decorator."""

    def __init__(
        self,
        input_table_mapping: Dict[str, str],
        output_table_name: str,
    ):
        """Initialize config.

        Args:
            input_table_mapping: Dict mapping parameter names to table/entity names
            Example: {"buildings_df": "RawBuilding", "meters_df": "RawMeterReading"}
            output_table_name: Table name to write results to
        """
        self.input_table_mapping = input_table_mapping
        self.output_table_name = output_table_name


def run_with_io(
    input_table_mapping: Dict[str, str],
    output_table_name: str,
):
    """Decorator enabling flexible pipeline invocation.

    Supports three modes:
    1. Database I/O Full Tenant: Loads all tenant data, executes, writes output
    2. Direct Mode: Accepts DataFrames directly (testing)
    3. CLI Mode: Parses command-line arguments for execution

    Args:
        input_table_mapping: Maps parameter names to entity/table names
        Example: {"buildings_df": "RawBuilding"}
        output_table_name: Entity/table name for output

    Usage:
        @run_with_io(
            input_table_mapping={"buildings_df": "RawBuilding", "meters_df": "RawMeterReading"},
            output_table_name="EnergyAuditResults"
        )
        def my_pipeline(buildings_df: pd.DataFrame, meters_df: pd.DataFrame, tenant_id: UUID, **params) -> pd.DataFrame:
            # Implementation
            return result_df

        # Invocation modes:
        # 1. Database mode: result = my_pipeline(tenant_id=uuid, write_output=True)
        # 2. Direct mode: result = my_pipeline(buildings_df=df1, meters_df=df2, tenant_id=uuid)
        # 3. CLI mode: python -m module --tenant-id UUID --write-output
    """
    config = RunWithIOConfig(input_table_mapping, output_table_name)

    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs) -> Optional[pd.DataFrame]:
            # Import here to avoid circular imports

            # Determine invocation mode
            has_dataframe_inputs = any(
                key in kwargs for key in config.input_table_mapping.keys()
            )
            has_db_interface = "db_interface" in kwargs
            has_tenant_id = "tenant_id" in kwargs

            # Mode 1: Direct DataFrame mode (testing)
            if has_dataframe_inputs:
                logger.info(f"Running {func.__name__} in DIRECT mode")
                result = func(*args, **kwargs)
                return result

            # Mode 2: Database I/O mode
            elif has_db_interface and has_tenant_id:
                db_interface = kwargs.pop("db_interface")
                tenant_id = kwargs.get("tenant_id")
                write_output = kwargs.pop("write_output", False)

                logger.info(
                    f"Running {func.__name__} in DATABASE I/O mode",
                    extra={"extra_fields": {"tenant_id": str(tenant_id)}},
                )

                # Load input tables
                loaded_data = {}
                for param_name, table_name in config.input_table_mapping.items():
                    try:
                        df = db_interface.bulk_read(
                            entity_name=table_name, tenant_id=tenant_id
                        )
                        loaded_data[param_name] = df
                        logger.info(
                            f"Loaded {len(df)} records from {table_name}",
                            extra={"extra_fields": {"entity": table_name}},
                        )
                    except Exception as e:
                        logger.error(f"Failed to load {table_name}: {e}", exc_info=True)
                        raise

                # Merge with other kwargs
                merged_kwargs = {**loaded_data, **kwargs}

                # Execute pipeline
                result = func(*args, **merged_kwargs)

                # Write output if requested
                if write_output and result is not None:
                    try:
                        db_interface.bulk_write(
                            entity_name=config.output_table_name,
                            df=result,
                            tenant_id=tenant_id,
                        )
                        logger.info(
                            f"Wrote {len(result)} records to {config.output_table_name}",
                            extra={
                                "extra_fields": {
                                    "output_table": config.output_table_name,
                                    "record_count": len(result),
                                }
                            },
                        )
                    except Exception as e:
                        logger.error(
                            f"Failed to write output to {config.output_table_name}: {e}",
                            exc_info=True,
                        )
                        raise

                return result

            else:
                logger.error(
                    "Invalid invocation: must provide either DataFrames or db_interface+tenant_id"
                )
                raise ValueError(
                    "Must provide either direct DataFrames or (db_interface, tenant_id, write_output)"
                )

        return wrapper

    return decorator


def run_script_from_cli(func: Callable):
    """Execute a @run_with_io decorated function from CLI with argument parsing.

    Parses standard arguments:
    - --tenant-id: UUID of tenant to process
    - --write-output: Flag to write results to database
    - --params: Key=value pairs for additional parameters

    Usage:
        if __name__ == "__main__":
            run_script_from_cli(my_pipeline_function)

    Then run:
        python -m src.batch_analytics.energy_audit \\
            --tenant-id 12345678-1234-5678-1234-567812345678 \\
            --write-output \\
            --params building_type=office energy_type=electricity
    """

    def parse_args():
        parser = argparse.ArgumentParser(description=f"Run {func.__name__} pipeline")
        parser.add_argument(
            "--tenant-id",
            type=str,
            required=True,
            help="Tenant UUID to process",
        )
        parser.add_argument(
            "--write-output",
            action="store_true",
            help="Write results to database",
        )
        parser.add_argument(
            "--params",
            nargs="*",
            help="Additional parameters as key=value pairs",
        )
        parser.add_argument(
            "--db-host",
            default=None,
            help="Override database host",
        )
        return parser.parse_args()

    args = parse_args()

    try:
        # Import here to avoid circular imports
        from src.db_interface.interface import DBInterface

        # Parse tenant ID
        tenant_id = UUID(args.tenant_id)

        # Parse additional parameters
        params = {}
        if args.params:
            for param in args.params:
                if "=" in param:
                    key, value = param.split("=", 1)
                    params[key] = value

        # Create database interface
        db_interface = DBInterface.from_settings()

        if not db_interface.health_check():
            logger.error("Cannot connect to database")
            sys.exit(1)

        logger.info(
            f"Starting CLI execution of {func.__name__}",
            extra={"extra_fields": {"tenant_id": str(tenant_id)}},
        )

        # Execute with database I/O
        result = func(
            db_interface=db_interface,
            tenant_id=tenant_id,
            write_output=args.write_output,
            **params,
        )

        if result is not None:
            logger.info(
                "Pipeline completed successfully",
                extra={
                    "extra_fields": {
                        "output_records": len(result),
                        "write_output": args.write_output,
                    }
                },
            )
        else:
            logger.info("Pipeline completed (no output)")

        db_interface.close()
        sys.exit(0)

    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        sys.exit(1)
