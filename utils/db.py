"""
Database connection utility — SQLAlchemy engine + session factory.
"""

import os
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://etl:etl@localhost:5432/nyc_taxi")

engine = create_engine(DATABASE_URL, pool_size=5, max_overflow=10)
Session = sessionmaker(bind=engine)


def get_engine():
    return engine


def test_connection():
    with engine.connect() as conn:
        result = conn.execute(text("SELECT 1"))
        print("✅ DB connection OK")
        return result
