"""Error handling and retry logic for dispatch analytics pipelines."""

import time
from typing import Callable, Any, Optional
from functools import wraps
import random
from src.utils.logging import logger


class RetryConfig:
    """Configuration for retry behavior."""

    def __init__(
        self,
        max_retries: int = 3,
        initial_delay: float = 1.0,
        max_delay: float = 60.0,
        exponential_base: float = 2.0,
        jitter: bool = True,
    ):
        """Initialize retry configuration.

        Args:
            max_retries: Maximum number of retry attempts
            initial_delay: Initial delay in seconds
            max_delay: Maximum delay in seconds
            exponential_base: Base for exponential backoff
            jitter: Whether to add random jitter to delays
        """
        self.max_retries = max_retries
        self.initial_delay = initial_delay
        self.max_delay = max_delay
        self.exponential_base = exponential_base
        self.jitter = jitter

    def get_delay(self, attempt: int) -> float:
        """Calculate delay for given attempt number (0-indexed).

        Args:
            attempt: Attempt number (0 = first retry after initial failure)

        Returns:
            Delay in seconds
        """
        delay = min(
            self.initial_delay * (self.exponential_base**attempt),
            self.max_delay,
        )

        if self.jitter:
            # Add random jitter: ±10% of delay
            jitter_amount = delay * 0.1
            delay += random.uniform(-jitter_amount, jitter_amount)

        return max(0, delay)


class PipelineException(Exception):
    """Base exception for pipeline errors."""

    pass


class MessageValidationError(PipelineException):
    """Raised when message validation fails."""

    pass


class DatabaseError(PipelineException):
    """Raised when database operation fails."""

    pass


class KafkaError(PipelineException):
    """Raised when Kafka operation fails."""

    pass


def retry_with_backoff(
    config: Optional[RetryConfig] = None,
    retryable_exceptions: tuple = (Exception,),
) -> Callable:
    """Decorator for retrying functions with exponential backoff.

    Args:
        config: RetryConfig instance (defaults to standard config)
        retryable_exceptions: Tuple of exception types to retry on

    Returns:
        Decorated function

    Example:
        @retry_with_backoff(
            config=RetryConfig(max_retries=3),
            retryable_exceptions=(DatabaseError, KafkaError)
        )
        def risky_operation():
            pass
    """
    if config is None:
        config = RetryConfig()

    # @wraps(func)
    # 作用是 保留原函数的名字、文档等元信息, 如果不加 @wraps，包装后的函数名字会变成 wrapper，丢失了原函数的信息。
    # 这对于调试和日志非常有用。初学者可以先记住：总是给装饰器加上 @wraps 是个好习惯。

    # def wrapper(*args, **kwargs) -> Any:
    # wrapper 就像一个 万能代理人：无论原函数要什么参数，它都能照单全收，然后转交给原函数。

    # last_exception
    # 记住最后一次出现的异常。在循环中，每次失败都会捕获异常，并把它保存到 last_exception。
    # 如果所有重试都失败（达到了最大重试次数），最后需要把这个异常抛出来，告诉调用者“到底发生了什么错误”。如果没有 last_exception，最后就不知道要抛出什么异常了。

    # last_exception = None？
    # 一开始还没有任何异常，所以先把它设为 None（空）。如果循环中一次异常都没发生（即第一次就成功），那 last_exception 始终是 None，最后就不会触发 raise last_exception（因为成功时函数已经提前 return 了，根本不会走到最后的 raise）。
    # 这只是为了让变量先有一个初始值，避免未定义的错误。

    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs) -> Any:
            last_exception = None
            for attempt in range(config.max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except retryable_exceptions as e:
                    last_exception = e

                    if attempt == config.max_retries:
                        logger.error(
                            f"Max retries exceeded for {func.__name__}",
                            extra={
                                "extra_fields": {
                                    "function": func.__name__,
                                    "attempt": attempt + 1,
                                    "error": str(e),
                                }
                            },
                        )
                        raise

                    delay = config.get_delay(attempt)
                    logger.warning(
                        f"Attempt {attempt + 1} failed, retrying in {delay:.2f}s",
                        extra={
                            "extra_fields": {
                                "function": func.__name__,
                                "attempt": attempt + 1,
                                "delay_seconds": delay,
                                "error": str(e),
                            }
                        },
                    )
                    time.sleep(delay)

            # Should not reach here
            raise last_exception or Exception(f"Unexpected error in {func.__name__}")

        return wrapper

    return decorator


def handle_transient_error(error: Exception) -> bool:
    """Determine if an error is transient (should be retried).

    Args:
        error: The exception to check

    Returns:
        True if transient, False if permanent
    """
    # Transient errors that should be retried
    transient_error_indicators = [
        "temporarily unavailable",
        "timeout",
        "connection refused",
        "connection reset",
        "deadlock",
        "too many connections",
    ]

    error_str = str(error).lower()
    return any(indicator in error_str for indicator in transient_error_indicators)
