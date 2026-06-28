"""Factory for creating typed command instances."""
from __future__ import annotations
# 允许在类型注解中使用尚未定义的类，
# 这是 Python 的“前向引用”兼容写法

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
        self,
        command_type: Literal[CommandType.HEALTH_CHECK],
        ctx: ExecutionContext,
        # Literal[CommandType.HEALTH_CHECK]：这个参数必须是精确的HEALTH_CHECK，不能是其他值
    ) -> HealthCheckCommand:
        """Create a HealthCheckCommand instance."""
        # 明确声明返回类型，和 @overload 配合，告诉 IDE 具体返回什么
        ...

    @overload
    def create_command(
        self, command_type: Literal[CommandType.BULK_READ], ctx: ExecutionContext
    ) -> BulkReadCommand:
        """Create a BulkReadCommand instance."""
        ...

    @overload
    def create_command(
        self, command_type: Literal[CommandType.BULK_WRITE], ctx: ExecutionContext
    ) -> BulkWriteCommand:
        """Create a BulkWriteCommand instance."""
        ...

    # 最后一个没有 @overload 的实现，实际运行的代码（真正干活的部分），
    # 这里只做简单的 if-else，返回对应的对象
    def create_command(self, command_type: CommandType, ctx: ExecutionContext):
        """Create a command instance based on the provided command type."""
        if command_type == CommandType.HEALTH_CHECK:
            return HealthCheckCommand(ctx.db_context)
        if command_type == CommandType.BULK_READ:
            return BulkReadCommand(ctx.db_context)
        if command_type == CommandType.BULK_WRITE:
            return BulkWriteCommand(ctx.db_context)

        raise ValueError(f"Unsupported command type: {command_type}")
