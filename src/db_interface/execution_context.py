from __future__ import annotations

from dataclasses import dataclass

from .context import DBContext


@dataclass(frozen=True)
class ExecutionContext:
    """Execution context container, similar to BMCL orchestration style."""

    db_context: DBContext
