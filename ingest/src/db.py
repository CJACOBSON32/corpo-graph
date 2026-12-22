"""Engine/session helpers. Connection string comes from DATABASE_URL."""
import os

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

DEFAULT_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/ownership_graph"


def get_url(url: str | None = None) -> str:
    return url or os.environ.get("DATABASE_URL", DEFAULT_URL)


def get_engine(url: str | None = None, **kw) -> Engine:
    return create_engine(get_url(url), pool_pre_ping=True, future=True, **kw)
