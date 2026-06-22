from __future__ import annotations

import pandas as pd

from .command_factory import CommandFactory
from .command_types import CommandType
from .execution_context import ExecutionContext


class BulkReadWorkflow:
    """Orchestrates bulk read flow via command factory."""

    def __init__(
        self, command_factory: CommandFactory, execution_context: ExecutionContext
    ):
        self.command_factory = command_factory
        self.execution_context = execution_context

    def run(
        self,
        schema: str,
        table: str,
        entity_name: str,
    ) -> pd.DataFrame:
        """Execute bulk read operation.

        Args:
            schema: Database schema name.
            table: Table name to read from.
            entity_name: Human-readable entity name.

        Returns:
            DataFrame containing all records from the table.
        """
        command = self.command_factory.create_command(
            CommandType.BULK_READ, self.execution_context
        )
        return command.execute(schema=schema, table=table, entity_name=entity_name)


class BulkWriteWorkflow:
    """Orchestrates bulk write flow via command factory."""

    def __init__(
        self, command_factory: CommandFactory, execution_context: ExecutionContext
    ):
        self.command_factory = command_factory
        self.execution_context = execution_context

    def run(
        self,
        schema: str,
        table: str,
        entity_name: str,
        df: pd.DataFrame,
    ) -> int:
        """Execute bulk write operation.

        Args:
            schema: Database schema name.
            table: Table name to write to.
            entity_name: Human-readable entity name.
            df: DataFrame containing records to write.

        Returns:
            Number of records successfully written.
        """
        command = self.command_factory.create_command(
            CommandType.BULK_WRITE, self.execution_context
        )
        return command.execute(
            schema=schema, table=table, entity_name=entity_name, df=df
        )
