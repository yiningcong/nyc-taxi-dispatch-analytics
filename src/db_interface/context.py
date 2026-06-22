from __future__ import annotations

import re

from sqlalchemy import MetaData
from sqlalchemy.orm import sessionmaker


class DBContext:
    """Shared database execution context for command objects."""

    _IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

    def __init__(self, engine, session_local: sessionmaker):
        self.engine = engine
        self.session_local = session_local
        self.metadata = MetaData()

    @classmethod
    def quoted_identifier(cls, value: str, kind: str) -> str:
        """Validate and quote SQL identifiers used in dynamic SQL fragments."""
        if not cls._IDENTIFIER_RE.match(value):
            raise ValueError(f"Invalid {kind}: {value!r}")
        return f'"{value}"'
