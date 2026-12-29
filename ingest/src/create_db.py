"""Create (or reset) the PostgreSQL database and all tables.

    python create_db.py                       # create DB if missing, create tables if missing
    python create_db.py --reset --yes         # DROP the database, then recreate (destroys all data)
    python create_db.py --url postgresql+psycopg://user:pw@host:5432/ownership_graph

Connection settings come from .env (copy .env-example); --url overrides them. Needs a role with
CREATEDB, or pre-create the empty database and the script will skip that step.
"""
import argparse
import sys

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError

from db import get_engine, get_url
from models import Base


def _admin_engine(url):
    return create_engine(url.set(database="postgres"), isolation_level="AUTOCOMMIT", future=True)


def database_exists(url) -> bool:
    with _admin_engine(url).connect() as c:
        return c.execute(text("SELECT 1 FROM pg_database WHERE datname = :n"), {"n": url.database}).scalar() is not None


def create_database(url) -> bool:
    """Returns True if the database was created, False if it already existed."""
    if database_exists(url):
        return False
    with _admin_engine(url).connect() as c:
        c.execute(text(f'CREATE DATABASE "{url.database}"'))
    return True


def drop_database(url) -> None:
    with _admin_engine(url).connect() as c:
        c.execute(text(f'DROP DATABASE IF EXISTS "{url.database}" WITH (FORCE)'))


def create_tables(engine) -> None:
    Base.metadata.create_all(engine)
    # gen_random_uuid() is built in from PG13; pg_trgm powers fuzzy name search and is optional.
    try:
        with engine.begin() as c:
            c.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            c.execute(text(
                "CREATE INDEX IF NOT EXISTS ix_entity_name_name_norm_trgm "
                "ON entity_name USING gin (name_norm gin_trgm_ops)"
            ))
    except SQLAlchemyError as e:
        print(f"note: pg_trgm index skipped ({e.__class__.__name__}); prefix search still works", file=sys.stderr)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", help="SQLAlchemy URL (default: built from .env)")
    ap.add_argument("--reset", action="store_true", help="drop the database first")
    ap.add_argument("--yes", action="store_true", help="confirm --reset")
    args = ap.parse_args(argv)

    url = make_url(get_url(args.url))
    if args.reset:
        if not args.yes:
            ap.error("--reset destroys all data in '%s'; add --yes to confirm" % url.database)
        drop_database(url)
        print(f"dropped database {url.database}")

    print("created database" if create_database(url) else "database exists", url.database)
    engine = get_engine(url.render_as_string(hide_password=False))
    create_tables(engine)
    print("tables:", ", ".join(sorted(Base.metadata.tables)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
