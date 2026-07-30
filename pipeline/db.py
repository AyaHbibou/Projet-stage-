import psycopg2
from sqlalchemy import create_engine

from config import DB_URL


def get_connection():
    """Connexion psycopg2 brute — utilisée pour les upserts (execute_values)."""
    return psycopg2.connect(DB_URL)


_engine = None


def get_engine():
    """Moteur SQLAlchemy — utilisé par pandas.read_sql() / to_sql() pour la
    lecture, plus pratique que psycopg2 brut pour charger des DataFrames."""
    global _engine
    if _engine is None:
        _engine = create_engine(DB_URL)
    return _engine