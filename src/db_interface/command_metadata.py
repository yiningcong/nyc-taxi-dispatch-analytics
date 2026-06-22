from __future__ import annotations

from enum import Enum
from functools import wraps
from typing import Any, Callable


class CommandSignature(str, Enum):
    BULK = "bulk"
    INCREMENTAL = "incremental"
    DIRECT = "direct"


class CommandIntent(str, Enum):
    READ = "read"
    MODIFY = "modify"


def command_signature(
    signature: CommandSignature,
    intent: CommandIntent,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Attach command metadata to interface methods."""

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return func(*args, **kwargs)

        # Preserve the original callable and enrich with metadata.
        setattr(wrapper, "command_signature", signature)
        setattr(wrapper, "command_intent", intent)
        return wrapper

    return decorator
