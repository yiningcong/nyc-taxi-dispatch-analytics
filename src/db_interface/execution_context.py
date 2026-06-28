from __future__ import annotations

from dataclasses import dataclass

from .context import DBContext


@dataclass(frozen=True)
class ExecutionContext:
    """Execution context container"""

    db_context: DBContext
