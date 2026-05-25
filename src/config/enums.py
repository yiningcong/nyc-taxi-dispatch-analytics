from enum import Enum


class DBDialectEnum(str, Enum):
    """Database dialect enum"""

    POSTGRESQL = "postgresql"


class EnvironmentEnum(str, Enum):
    """Application environment"""

    LOCAL = "local"
    DEV = "dev"
    PROD = "prod"


class LogLevelEnum(str, Enum):
    """Logging level"""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
