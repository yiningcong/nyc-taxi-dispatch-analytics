"""Structured logging configuration for vehicle dispatch strategies."""

import logging
import json
import sys
from datetime import datetime, timezone
from src.config.settings import settings


class JSONFormatter(logging.Formatter):
    """Structured JSON logging formatter."""

    def format(self, record: logging.LogRecord) -> str:
        """Format log record as JSON string."""
        log_data = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        # Add exception info if present
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        # Add extra fields if present
        if hasattr(record, "extra_fields"):
            log_data.update(record.extra_fields)

        return json.dumps(log_data, default=str)


def setup_logging():
    """Initialize structured logging for the application.
    Returns:
        logging.Logger: Configured logger instance.
    """
    logger = logging.getLogger("vehicle_dispatch")
    # Set minimum severity level(DEBUG, INFO, WARNING, ERROR)
    # Example: if set to INFO, DEBUG logs will be ignored
    logger.setLevel(settings.log_level.value)

    # Prevent duplicate handlers, check if logger already has handlers attached
    # or else each log message appear twice
    if logger.handlers:
        return logger

    # Console handler with JSON formatting
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(JSONFormatter())
    logger.addHandler(console_handler)

    logger.info(
        f"Logging initialized | App: {settings.app_name} | Environment: {settings.environment.value} | Level: {settings.log_level.value}",
        extra={"extra_fields": {"component": "logging"}},
    )

    return logger


# Singleton logger instance
logger = setup_logging()

# why this pattern is powerful?
# 1. Structured logging - JSON format is parsable by log management tools (ELK, Datadog, etc.)
# 2. Singleton pattern - One logger instance for entire app
# 3. Extra fields - Add custom context without changing log format
# 4. Exception handling - Automatically captures stack traces
# 5. Environment-aware - Different log levels per environment

# Handler: A handler is an output destination for your log messages. It determines WHERE the log goes.
# Different handlers = different destinations
# console_handler = logging.StreamHandler()    # → Console/terminal
# file_handler = logging.FileHandler("app.log") # → File
# http_handler = logging.HTTPHandler(...)       # → Web server
# syslog_handler = logging.SysLogHandler(...)   # → System log
# smtp_handler = logging.SMTPHandler(...)       # → Email

# Step 1: Logger receives message (logger.info("User logged in"))
# Step 2: Logger checks level (INFO >= settings.log_level)
# Step 3: Logger passes message to handlers (console_handler, file_handler, etc.)
# Step 4: Each handler formats message (JSONFormatter) and outputs to destination (console
# Step 5: Format messaged as JSON string with timestamp, level, logger name, message, and any extra fields or exceptions
# Step 6: Write to destination, app.log file
