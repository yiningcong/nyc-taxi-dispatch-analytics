from pathlib import Path
from pydantic import BaseModel, computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict
from src.config.enums import DBDialectEnum, EnvironmentEnum, LogLevelEnum

# Get project root
PROJECT_ROOT = Path(__file__).parent.parent.parent


class DatabaseConfig(BaseModel):
    """Database connection configuration with validation."""

    dialect: DBDialectEnum = DBDialectEnum.POSTGRESQL
    host: str = "localhost"
    port: int = 5433
    username: str = "postgres"
    password: str = "password"
    database: str = "dispatch_analytics_db"
    db_schema: str = "dispatch"

    @computed_field
    @property
    def connection_url(self) -> str:
        """Computed connection string for SQLAlchemy"""
        return (
            f"{self.dialect.value}://{self.username}:{self.password}@"
            f"{self.host}:{self.port}/{self.database}"
        )


class KafkaConfig(BaseModel):
    """Kafka connection configuration with validation."""

    bootstrap_servers: str = "127.0.0.1:9092"
    consumer_group: str = "nyc-taxi-dispatch-analytics-consumer"
    topics: str = "taxi.trip,vehicle.status,driver.status,dispatch.requested"

    @computed_field
    @property
    def topic_list(self) -> list[str]:
        """Parse comma-separated topics into list"""
        return [t.strip() for t in self.topics.split(",")]


class Settings(BaseSettings):
    """Environment variables with priority over .env file"""

    model_config = SettingsConfigDict(
        env_file=str(PROJECT_ROOT / ".env"),
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        case_sensitive=False,
        extra="ignore",
    )

    # Application
    app_name: str = "nyc-taxi-dispatch-analytics"
    environment: EnvironmentEnum = EnvironmentEnum.LOCAL
    log_level: LogLevelEnum = LogLevelEnum.INFO

    # Database
    db_host: str = "localhost"
    db_port: int = 5433
    db_username: str = "postgres"
    db_password: str = "password"
    db_name: str = "dispatch_analytics_db"
    db_schema: str = "dispatch"

    # Kafka
    kafka_bootstrap_servers: str = "127.0.0.1:9092"
    kafka_consumer_group: str = "nyc-taxi-dispatch-analytics-consumer"
    kafka_topics: str = "taxi.trip,vehicle.status,driver.status,dispatch.requested"

    @computed_field
    @property
    def database(self) -> DatabaseConfig:
        """Computed database config object"""
        return DatabaseConfig(
            host=self.db_host,
            port=self.db_port,
            username=self.db_username,
            password=self.db_password,
            database=self.db_name,
            db_schema=self.db_schema,
        )

    @computed_field
    @property
    def database_url(self) -> str:
        """Computed SQLAlchemy database URL for compatibility with existing callers."""
        return self.database.connection_url

    @computed_field
    @property
    def kafka(self) -> KafkaConfig:
        """Computed Kafka config object"""
        return KafkaConfig(
            bootstrap_servers=self.kafka_bootstrap_servers,
            consumer_group=self.kafka_consumer_group,
            topics=self.kafka_topics,
        )


# Singleton instance for use throughout application
settings = Settings()


# Why this pattern is powerful?
# Environment variables need to be FLAT (one variable per value)
# Python code wants NESTED objects (logical grouping)

# 1. Define flat settings for env loading
# 2. Define nested config classes for code organization
# 3. Use computed properties to bridge them

# Different responsibilities:
# 1. DatabaseConfig = How to use database (connection logic)
# 2. Settings.db_* = Where to get values (environment loading)
# 3. Settings.database = Bridge between loading and usage
