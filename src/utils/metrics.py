"""Prometheus metrics for vehicle dispatch monitoring."""

from prometheus_client import Counter, Histogram, Gauge
import time
from functools import wraps
from src.utils.logging import logger


# Message processing metrics
messages_processed = Counter(
    "messages_processed_total",
    "Total number of messages processed",
    ["event_type", "status"],
)

messages_failed = Counter(
    "messages_failed_total",
    "Total number of messages that failed processing",
    ["event_type", "error_type"],
)

message_processing_duration = Histogram(
    "message_processing_duration_seconds",
    "Time spent processing a message",
    ["event_type"],
)

# Database metrics
database_operations = Counter(
    "database_operations_total",
    "Total database operations",
    ["operation", "table", "status"],
)

database_operation_duration = Histogram(
    "database_operation_duration_seconds",
    "Time spent on database operation",
    ["operation", "table"],
)

# Consumer metrics
consumer_lag = Gauge(
    "consumer_lag_seconds",
    "Consumer lag in seconds",
)

active_connections = Gauge(
    "active_database_connections",
    "Number of active database connections",
)

ingestion_errors = Counter(
    "ingestion_errors_total",
    "Total ingestion errors by type",
    ["error_type"],
)


def track_message_processing(event_type: str):
    """Decorator to track message processing metrics.

    Args:
        event_type: Type of event being processed

    Usage:
        @track_message_processing("dispatch.requested")
        def handle_dispatch_requested(message, db_interface):
            pass
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            start_time = time.time()
            try:
                result = func(*args, **kwargs)
                duration = time.time() - start_time

                status = "success" if result else "failure"
                messages_processed.labels(
                    event_type=event_type,
                    status=status,
                ).inc()

                message_processing_duration.labels(
                    event_type=event_type,
                ).observe(duration)

                logger.info(
                    "Message processed",
                    extra={
                        "extra_fields": {
                            "event_type": event_type,
                            "duration_seconds": duration,
                            "status": status,
                        }
                    },
                )
                return result
            except Exception as e:
                duration = time.time() - start_time
                error_type = type(e).__name__

                messages_failed.labels(
                    event_type=event_type,
                    error_type=error_type,
                ).inc()

                ingestion_errors.labels(error_type=error_type).inc()

                logger.error(
                    "Message processing failed",
                    extra={
                        "extra_fields": {
                            "event_type": event_type,
                            "error_type": error_type,
                            "duration_seconds": duration,
                        }
                    },
                )
                raise

        return wrapper

    return decorator


def track_database_operation(operation: str, table: str):
    """Decorator to track database operation metrics.

    Args:
        operation: Type of operation (insert, update, select, etc.)
        table: Table name being accessed

    Usage:
        @track_database_operation("insert", "ride_requests")
        def insert_dispatch_request(self, ...):
            pass
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            start_time = time.time()
            try:
                result = func(*args, **kwargs)
                duration = time.time() - start_time

                database_operations.labels(
                    operation=operation,
                    table=table,
                    status="success",
                ).inc()

                database_operation_duration.labels(
                    operation=operation,
                    table=table,
                ).observe(duration)

                return result
            except Exception as e:
                duration = time.time() - start_time

                database_operations.labels(
                    operation=operation,
                    table=table,
                    status="failure",
                ).inc()

                logger.error(
                    "Database operation failed",
                    extra={
                        "extra_fields": {
                            "operation": operation,
                            "table": table,
                            "duration_seconds": duration,
                            "error": str(e),
                        }
                    },
                )
                raise

        return wrapper

    return decorator


class MetricsServer:
    """Simple metrics HTTP server for Prometheus scraping."""

    @staticmethod
    def get_metrics_app():
        """Get FastAPI app for metrics endpoint.

        Returns:
            FastAPI application for /metrics endpoint
        """
        try:
            from fastapi import FastAPI
            from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
            from fastapi.responses import Response

            app = FastAPI(title="Dispatch Analytics Metrics")

            @app.get("/metrics")
            async def metrics():
                """Return Prometheus metrics."""
                return Response(
                    content=generate_latest(),
                    media_type=CONTENT_TYPE_LATEST,
                )

            @app.get("/health")
            async def health():
                """Return health status."""
                return {"status": "healthy"}

            return app
        except ImportError:
            logger.warning("FastAPI not installed, metrics server unavailable")
            return None
