"""Atlas migration configuration for database versioning.

Atlas is a migration engine that works with SQLAlchemy schemas.
This configuration enables automatic migration generation and application.

Usage:
    # Generate migration from ORM changes
    atlas migrate diff --env dev --var server=localhost

    # Apply migrations
    atlas migrate apply --env dev --var server=localhost

    # View migration status
    atlas migrate status --env dev

See atlas.hcl for full configuration.
"""

# SQLAlchemy session setup for Atlas
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from src.config.settings import settings
from src.models.sqlalchemy_models import Base


def get_engine():
    """Get SQLAlchemy engine for Atlas migrations."""
    return create_engine(
        settings.database_url,
        echo=False,
    )


def get_session_factory():
    """Get session factory for database operations."""
    engine = get_engine()
    return sessionmaker(bind=engine)


def create_all_tables():
    """Create all tables defined in ORM models."""
    engine = get_engine()
    Base.metadata.create_all(engine)


def drop_all_tables():
    """Drop all tables (WARNING: Deletes all data!).

    Only use in development/testing environments!
    """
    engine = get_engine()
    Base.metadata.drop_all(engine)
