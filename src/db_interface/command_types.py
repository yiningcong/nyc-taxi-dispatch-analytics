"""Command type enumeration for database operations."""
from __future__ import annotations

from enum import Enum


class CommandType(str, Enum):
    """Enumeration of supported database command types.

    Attributes:
        HEALTH_CHECK: Database connectivity verification command.
        BULK_READ: Bulk data retrieval from a table.
        BULK_WRITE: Bulk data insertion/update to a table.
    """

    HEALTH_CHECK = "health_check"
    BULK_READ = "bulk_read"
    BULK_WRITE = "bulk_write"
