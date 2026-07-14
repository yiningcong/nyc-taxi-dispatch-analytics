"""Database interface for vehicle dispatch analytics.
Handles all database operations through command-style execution.
The interface keeps the orchestration layer for dispatch workflows.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from time import perf_counter
from typing import Any, Optional

import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.config.settings import settings
from src.utils.logging import logger

from .command_factory import CommandFactory
from .command_metadata import CommandIntent, CommandSignature, command_signature
from .command_types import CommandType
from .context import DBContext
from .entity_mappings import resolve_read_entity, resolve_write_entity
from .execution_context import ExecutionContext
from .workflows import BulkReadWorkflow, BulkWriteWorkflow


@dataclass(frozen=True)
class CommandExecutionRecord:
    """Record of a command execution for audit and performance tracking.

    Attributes:
        command_type: Type of command that was executed.
        started_at_utc: UTC timestamp when execution started.
        duration_ms: Execution duration in milliseconds.
        success: Whether the command completed successfully.
        error: Error message if the command failed, None otherwise.
    """

    command_type: CommandType
    started_at_utc: datetime
    duration_ms: float
    success: bool
    error: Optional[str] = None


class DBInterface:
    """Database interface for vehicle dispatch operations.

    Provides command-based database access with automatic history tracking,
    entity mapping, and workflow orchestration for bulk read/write operations.

    Args:
        connection_string: SQLAlchemy database connection URL.
    """

    def __init__(self, connection_string: str):
        """Initialize database interface with connection configuration.

        Args:
            connection_string: SQLAlchemy connection string (e.g., postgresql://...).
        """
        self.engine = create_engine(
            connection_string,
            pool_pre_ping=True,
            echo=False,
        )
        self.SessionLocal = sessionmaker(bind=self.engine)

        self.context = DBContext(self.engine, self.SessionLocal)
        # DBContext 只管提供数据库工具。

        self.command_factory = CommandFactory()
        # CommandFactory 只管根据命令类型创建对应的命令对象。

        self.metadata = self.context.metadata
        self._command_history: list[CommandExecutionRecord] = []

        # BulkReadCommand 只管执行具体的读取逻辑（它知道自己要读哪个表、怎么过滤）。
        # _execute_command 只管把“计时、日志、错误记录”做好，然后委托给命令对象执行。
        # create_execution_context: 返回 ExecutionContext(db_context=...)

    def create_execution_context(self) -> ExecutionContext:
        """Create an execution context for command execution.

        Returns:
            ExecutionContext with database configuration.
        """
        return ExecutionContext(db_context=self.context)

    def _execute_command(self, command_type: CommandType, **kwargs) -> Any:
        """Execute a database command with automatic history tracking.

        Args:
            command_type: Type of command to execute.
            **kwargs: Arguments to pass to the command's execute method.

        Returns:
            Result from command execution.

        Raises:
            Exception: If command execution fails.
        """
        started_at = datetime.utcnow()
        t0 = perf_counter()
        command = self.command_factory.create_command(
            command_type, self.create_execution_context()
        )
        try:
            result = command.execute(**kwargs)
            duration_ms = (perf_counter() - t0) * 1000
            self._command_history.append(
                CommandExecutionRecord(
                    command_type=command_type,
                    started_at_utc=started_at,
                    duration_ms=duration_ms,
                    success=True,
                )
            )
            logger.info(
                "Command executed",
                extra={
                    "extra_fields": {
                        "command_type": command_type.value,
                        "duration_ms": round(duration_ms, 2),
                        "success": True,
                    }
                },
            )
            return result
        except Exception as exc:
            duration_ms = (perf_counter() - t0) * 1000
            self._command_history.append(
                CommandExecutionRecord(
                    command_type=command_type,
                    started_at_utc=started_at,
                    duration_ms=duration_ms,
                    success=False,
                    error=str(exc),
                )
            )
            logger.error(
                "Command failed",
                extra={
                    "extra_fields": {
                        "command_type": command_type.value,
                        "duration_ms": round(duration_ms, 2),
                        "success": False,
                        "error": str(exc),
                    }
                },
            )
            raise

    # _execute_command 被调用
    #     │
    #     ▼
    # ① self.create_execution_context()
    #     │  → 返回一个 ExecutionContext 盒子（里面装着 DBContext）
    #     │
    #     ▼
    # ② command_factory.create_command(
    #         command_type,       ← 指定要什么类型的工人
    #         ① 返回的盒子         ← 把盒子塞给工人
    #     )
    #     │  → 返回一个具体的命令对象（比如 BulkReadCommand）
    #     │
    #     ▼
    # ③ command.execute()        ← 工人打开盒子，拿出工具干活

    def get_command_history(self) -> list[CommandExecutionRecord]:
        """Retrieve the execution history of all commands.

        Returns:
            List of command execution records.
        """
        return list(self._command_history)

    def clear_command_history(self) -> None:
        """Clear all command execution records."""
        self._command_history.clear()

    def undo_last_command(self) -> None:
        """Undo the last command execution.

        Raises:
            NotImplementedError: This feature is not yet implemented.
        """
        raise NotImplementedError(
            "Undo support is not implemented yet for this interface."
        )

    @classmethod
    def _quoted_identifier(cls, value: str, kind: str) -> str:
        """Quote a SQL identifier for the database dialect.

        Args:
            value: The identifier to quote.
            kind: The kind of identifier ('table', 'column', etc.).

        Returns:
            Quoted identifier string.
        """
        return DBContext.quoted_identifier(value, kind)

    @command_signature(CommandSignature.DIRECT, CommandIntent.READ)
    def health_check(self) -> bool:
        """Execute a database health check.

        Returns:
            True if database is healthy, False otherwise.
        """
        return self._execute_command(CommandType.HEALTH_CHECK)

    @classmethod
    def from_settings(cls) -> "DBInterface":
        """Create a DBInterface from application settings.

        Returns:
            DBInterface instance configured with settings.
        """
        return cls(settings.database.connection_url)

    @command_signature(CommandSignature.BULK, CommandIntent.READ)
    def bulk_read(self, entity_name: str) -> pd.DataFrame:
        """Read all records from an entity table.

        Args:
            entity_name: Logical entity name to read.

        Returns:
            DataFrame containing all active records.
        """
        schema, table = resolve_read_entity(entity_name)
        workflow = BulkReadWorkflow(
            self.command_factory, self.create_execution_context()
        )
        started_at = datetime.utcnow()
        t0 = perf_counter()
        try:
            result = workflow.run(
                schema=schema,
                table=table,
                entity_name=entity_name,
            )
            duration_ms = (perf_counter() - t0) * 1000
            self._command_history.append(
                CommandExecutionRecord(
                    command_type=CommandType.BULK_READ,
                    started_at_utc=started_at,
                    duration_ms=duration_ms,
                    success=True,
                )
            )
            return result
        except Exception as exc:
            duration_ms = (perf_counter() - t0) * 1000
            self._command_history.append(
                CommandExecutionRecord(
                    command_type=CommandType.BULK_READ,
                    started_at_utc=started_at,
                    duration_ms=duration_ms,
                    success=False,
                    error=str(exc),
                )
            )
            raise

    @command_signature(CommandSignature.BULK, CommandIntent.MODIFY)
    def bulk_write(self, entity_name: str, df: pd.DataFrame) -> int:
        """Write DataFrame records to an entity table.

        Args:
            entity_name: Logical entity name for the output.
            df: DataFrame containing records to write.

        Returns:
            Number of records written.
        """
        schema, table = resolve_write_entity(entity_name)
        workflow = BulkWriteWorkflow(
            self.command_factory, self.create_execution_context()
        )
        started_at = datetime.utcnow()
        t0 = perf_counter()
        try:
            result = workflow.run(
                schema=schema,
                table=table,
                entity_name=entity_name,
                df=df,
            )
            duration_ms = (perf_counter() - t0) * 1000
            self._command_history.append(
                CommandExecutionRecord(
                    command_type=CommandType.BULK_WRITE,
                    started_at_utc=started_at,
                    duration_ms=duration_ms,
                    success=True,
                )
            )
            return result
        except Exception as exc:
            duration_ms = (perf_counter() - t0) * 1000
            self._command_history.append(
                CommandExecutionRecord(
                    command_type=CommandType.BULK_WRITE,
                    started_at_utc=started_at,
                    duration_ms=duration_ms,
                    success=False,
                    error=str(exc),
                )
            )
            raise

    @command_signature(CommandSignature.BULK, CommandIntent.READ)
    def load_taxi_trips(self) -> pd.DataFrame:
        """Load all taxi trip records.

        Returns:
            DataFrame of taxi trip data.
        """
        return self.bulk_read("TaxiTrip")

    @command_signature(CommandSignature.BULK, CommandIntent.READ)
    def load_vehicle_profiles(self) -> pd.DataFrame:
        """Load all vehicle profile records.

        Returns:
            DataFrame of vehicle profile data.
        """
        return self.bulk_read("VehicleProfile")

    @command_signature(CommandSignature.BULK, CommandIntent.READ)
    def load_driver_profiles(self) -> pd.DataFrame:
        """Load all driver profile records.

        Returns:
            DataFrame of driver profile data.
        """
        return self.bulk_read("DriverProfile")

    @command_signature(CommandSignature.BULK, CommandIntent.MODIFY)
    def write_dispatch_recommendations(self, df: pd.DataFrame) -> int:
        """Write dispatch recommendation records.

        Args:
            df: DataFrame with recommendation data.

        Returns:
            Number of recommendations written.
        """
        return self.bulk_write("DispatchRecommendation", df)

    @command_signature(CommandSignature.BULK, CommandIntent.MODIFY)
    def write_dispatch_demand_forecasts(self, df: pd.DataFrame) -> int:
        """Write dispatch demand forecast records.

        Args:
            df: DataFrame with forecast data.

        Returns:
            Number of forecasts written.
        """
        return self.bulk_write("DispatchDemandForecast", df)

    def close(self):
        """Close database connections and clean up resources."""
        self.engine.dispose()
        logger.info("Database connections closed")

    def __enter__(self) -> "DBInterface":
        """Enter context manager — returns self for use in with blocks.

        Usage::

            with DBInterface.from_settings() as db:
                db.health_check()
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> bool:
        """Exit context manager — always closes the database connection.

        Returns False so any exception that occurred inside the block
        propagates naturally.
        """
        self.close()
        return False
