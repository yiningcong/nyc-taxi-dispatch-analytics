"""Factory for creating typed command instances."""
from __future__ import annotations

from typing import Literal, overload

from .command_types import CommandType
from .commands import (
    BulkReadCommand,
    BulkWriteCommand,
    HealthCheckCommand,
)
from .execution_context import ExecutionContext


class CommandFactory:
    """Factory that resolves command types to concrete command implementations.

    Uses overloaded create_command method to provide type-safe command creation
    based on the CommandType enum value, enabling static type analysis.
    """

    @overload
    def create_command(
        self, command_type: Literal[CommandType.HEALTH_CHECK], ctx: ExecutionContext
    ) -> HealthCheckCommand:
        ...

    @overload
    def create_command(
        self, command_type: Literal[CommandType.BULK_READ], ctx: ExecutionContext
    ) -> BulkReadCommand:
        ...

    @overload
    def create_command(
        self, command_type: Literal[CommandType.BULK_WRITE], ctx: ExecutionContext
    ) -> BulkWriteCommand:
        ...

    def create_command(self, command_type: CommandType, ctx: ExecutionContext):
        if command_type == CommandType.HEALTH_CHECK:
            return HealthCheckCommand(ctx.db_context)
        if command_type == CommandType.BULK_READ:
            return BulkReadCommand(ctx.db_context)
        if command_type == CommandType.BULK_WRITE:
            return BulkWriteCommand(ctx.db_context)

        raise ValueError(f"Unsupported command type: {command_type}")
