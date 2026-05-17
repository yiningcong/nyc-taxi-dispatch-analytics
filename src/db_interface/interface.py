from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import sessionmaker
import os

class DBInterface:
    def __init__(self, connection_string: str):
        self.engine = create_engine(connection_string)
        self.SessionLocal = sessionmaker(bind=self.engine)

    def insert_raw_data(self, model_class, data_dict):
        """Insert a single record into the database."""
        session = self.SessionLocal()
        try:
            obj = model_class(**data_dict)
            # unpacks the dictionary into keyword arguments
            # if model_class == User, and data_dict={"username": "john_doe", "email": "john@example.com"}, then obj=User(username="john_doe", email="john@example.com")
            session.add(obj)
            session.commit()
            return obj.id
        except Exception as e:
            session.rollback()
            raise e
        finally:
            session.close()

    def upsert_raw_data(self, model_class, data_dict, unique_key: str):
        """Insert or update based on unique key."""
        session = self.SessionLocal()
        try:
            existing = session.query(model_class).filter(
                getattr(model_class, unique_key) == data_dict[unique_key]
            ).first()
            if existing:
                for key, value in data_dict.items():
                    setattr(existing, key, value)
            else:
                obj = model_class(**data_dict)
                session.add(obj)
            
            session.commit()
        except Exception as e:
            session.rollback()
            raise e
        finally:
            session.close()
        
    @classmethod
    def create_from_env(cls):
        """Create from environment variable."""
        db_url = os.getenv("DATABASE_URL")
        return cls(db_url)
