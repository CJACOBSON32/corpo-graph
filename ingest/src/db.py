"""Engine helpers. Connection settings come from a .env file (or real environment variables).

Precedence: explicit url argument > DATABASE_URL > POSTGRES_* variables.
"""
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL, Engine

# .env sits next to this file, so scripts work from any directory. Real environment variables win.
load_dotenv(Path(__file__).resolve().with_name(".env"))


def get_url(url: str | None = None) -> str:
    if url:
        return url
    if os.environ.get("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    missing = [k for k in ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB") if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"Missing {', '.join(missing)}: copy .env-example to .env and fill it in")
    return URL.create(
        "postgresql+psycopg",
        username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],  # URL.create handles special characters
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        database=os.environ["POSTGRES_DB"],
    ).render_as_string(hide_password=False)


def get_engine(url: str | None = None, **kw) -> Engine:
    return create_engine(get_url(url), pool_pre_ping=True, future=True, **kw)
