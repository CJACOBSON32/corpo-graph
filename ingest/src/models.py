"""SQLAlchemy 2.0 models for the corporate-ownership graph DB.

Mirrors claude/architecture.md (Dec 2026). The DB is a pruned, indexed layer that is
always rebuilt from staged data; never edit rows by hand.

Enumerated columns are stored as VARCHAR + CHECK constraint rather than native
PostgreSQL ENUM types, so adding a value later is a one-line constraint change
instead of an ALTER TYPE migration.
"""
from __future__ import annotations

import enum
import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    MetaData,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(constraint_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


# --------------------------------------------------------------------------- enums
class _Str(str, enum.Enum):
    def __str__(self) -> str:  # so f"{EdgeType.consolidates}" -> "consolidates"
        return self.value


class EntityKind(_Str):
    company = "company"
    fund = "fund"
    adviser = "adviser"
    person = "person"


class NameType(_Str):
    legal = "legal"
    other = "other"
    brand = "brand"
    former = "former"
    transliterated = "transliterated"


class IdType(_Str):
    CIK = "CIK"
    LEI = "LEI"
    CUSIP = "CUSIP"
    ISIN = "ISIN"
    FIGI = "FIGI"
    TICKER = "TICKER"
    QID = "QID"
    CRD = "CRD"
    SEC_FILE = "SEC_FILE"
    PFID = "PFID"


class EdgeType(_Str):
    consolidates = "consolidates"  # Ex.21, GLEIF
    holds_5pct = "holds_5pct"  # 13D/G
    institutional_holding = "institutional_holding"  # 13F
    insider = "insider"  # Form 3/4/5
    manages = "manages"  # ADV 7.B.1 (adviser -> fund)
    adviser_owner = "adviser_owner"  # ADV Sched A/B
    related_person = "related_person"  # ADV 7.A, Form D
    principal_stockholder = "principal_stockholder"  # S-1 / 424B4 / 10-K Item 12
    bdc_investment = "bdc_investment"  # BDC soi.tsv


class Instrument(_Str):
    equity = "equity"
    debt = "debt"
    other = "other"


class Affiliation(_Str):
    control = "control"
    affiliated = "affiliated"
    non_affiliated = "non_affiliated"


class ValuationBasis(_Str):
    market = "market"  # shares x price
    implied_13f = "13f_implied"
    fund_gav = "fund_gav"  # ADV 7.B.1 gross asset value
    manual = "manual"


class ReviewStatus(_Str):
    pending = "pending"
    accepted = "accepted"
    rejected = "rejected"


def _in(column: str, enum_cls: type[enum.Enum], nullable: bool = False) -> str:
    vals = ", ".join(f"'{m.value}'" for m in enum_cls)
    expr = f"{column} IN ({vals})"
    return f"{column} IS NULL OR {expr}" if nullable else expr


# --------------------------------------------------------------------------- tables
class Entity(Base):
    """Internal UUID hub. `name` is the single display name (current legal name)."""

    __tablename__ = "entity"

    entity_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=func.gen_random_uuid()
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    jurisdiction: Mapped[Optional[str]] = mapped_column(String(32))
    is_public: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    names: Mapped[list["EntityName"]] = relationship(back_populates="entity", cascade="all, delete-orphan")
    identifiers: Mapped[list["Identifier"]] = relationship(back_populates="entity", cascade="all, delete-orphan")

    __table_args__ = (CheckConstraint(_in("kind", EntityKind), name="kind"),)


class EntityName(Base):
    """Every name a user might search for. The Graph API search index is built on name_norm."""

    __tablename__ = "entity_name"

    entity_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("entity.entity_id", ondelete="CASCADE"), primary_key=True
    )
    name_norm: Mapped[str] = mapped_column(Text, primary_key=True)
    name_type: Mapped[str] = mapped_column(String(16), primary_key=True)
    source: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    valid_from: Mapped[Optional[date]] = mapped_column(Date)
    valid_to: Mapped[Optional[date]] = mapped_column(Date)

    entity: Mapped[Entity] = relationship(back_populates="names")

    __table_args__ = (
        CheckConstraint(_in("name_type", NameType), name="name_type"),
        # prefix search ("hbo%"); a pg_trgm GIN index for fuzzy search is added in create_db.py
        Index("ix_entity_name_name_norm", "name_norm", postgresql_ops={"name_norm": "text_pattern_ops"}),
    )


class Identifier(Base):
    __tablename__ = "identifier"

    id_type: Mapped[str] = mapped_column(String(16), primary_key=True)
    id_value: Mapped[str] = mapped_column(String(64), primary_key=True)
    entity_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("entity.entity_id", ondelete="CASCADE"), nullable=False, index=True
    )
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    match_confidence: Mapped[Decimal] = mapped_column(Numeric(4, 3), nullable=False, server_default=text("1"))

    entity: Mapped[Entity] = relationship(back_populates="identifiers")

    __table_args__ = (
        CheckConstraint(_in("id_type", IdType), name="id_type"),
        CheckConstraint("match_confidence BETWEEN 0 AND 1", name="match_confidence"),
    )


class OwnershipEdge(Base):
    """owner_id -> owned_id. pct is usually NULL (only 13D/G and principal-stockholder tables state one)."""

    __tablename__ = "ownership_edge"

    edge_id: Mapped[int] = mapped_column(BigInteger, Identity(always=False), primary_key=True)
    owner_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("entity.entity_id", ondelete="CASCADE"), nullable=False)
    owned_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("entity.entity_id", ondelete="CASCADE"), nullable=False)
    edge_type: Mapped[str] = mapped_column(String(32), nullable=False)

    pct: Mapped[Optional[Decimal]] = mapped_column(Numeric(8, 5))
    pct_range: Mapped[Optional[str]] = mapped_column(String(16))  # banded, e.g. '25-50' (Form ADV)
    shares: Mapped[Optional[Decimal]] = mapped_column(Numeric(24, 4))
    role: Mapped[Optional[str]] = mapped_column(Text)  # related_person / principal_stockholder
    # bdc_investment only; NULL affiliation = unknown, not non-affiliated
    instrument: Mapped[Optional[str]] = mapped_column(String(8))
    fair_value_usd: Mapped[Optional[Decimal]] = mapped_column(Numeric(24, 2))
    affiliation: Mapped[Optional[str]] = mapped_column(String(16))

    source_filing_url: Mapped[str] = mapped_column(Text, nullable=False)
    as_of_date: Mapped[date] = mapped_column(Date, nullable=False)
    confidence: Mapped[Decimal] = mapped_column(Numeric(4, 3), nullable=False)

    __table_args__ = (
        CheckConstraint(_in("edge_type", EdgeType), name="edge_type"),
        CheckConstraint(_in("instrument", Instrument, nullable=True), name="instrument"),
        CheckConstraint(_in("affiliation", Affiliation, nullable=True), name="affiliation"),
        CheckConstraint("owner_id <> owned_id", name="no_self_loop"),
        CheckConstraint("pct IS NULL OR pct BETWEEN 0 AND 100", name="pct_range_0_100"),
        CheckConstraint("confidence BETWEEN 0 AND 1", name="confidence"),
        # makes re-ingestion idempotent: same filing, same pair, same type = same edge
        UniqueConstraint("owner_id", "owned_id", "edge_type", "source_filing_url", "as_of_date", name="natural_key"),
        Index("ix_ownership_edge_owner", "owner_id", "edge_type"),
        Index("ix_ownership_edge_owned", "owned_id", "edge_type"),
    )


class ValuationSnapshot(Base):
    """Dated, per share class. market_cap for an entity = sum over classes; never sum duplicate rows."""

    __tablename__ = "valuation_snapshot"

    entity_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("entity.entity_id", ondelete="CASCADE"), primary_key=True)
    as_of_date: Mapped[date] = mapped_column(Date, primary_key=True)
    share_class: Mapped[str] = mapped_column(String(32), primary_key=True, server_default=text("'ALL'"))
    valuation_basis: Mapped[str] = mapped_column(String(16), primary_key=True)
    shares_outstanding: Mapped[Optional[Decimal]] = mapped_column(Numeric(24, 2))
    price: Mapped[Optional[Decimal]] = mapped_column(Numeric(18, 6))
    market_cap: Mapped[Optional[Decimal]] = mapped_column(Numeric(26, 2))
    source_url: Mapped[Optional[str]] = mapped_column(Text)

    __table_args__ = (CheckConstraint(_in("valuation_basis", ValuationBasis), name="valuation_basis"),)


class ReviewQueue(Base):
    """Uncertain matches (mostly Ex.21 subsidiary names). Accepted rows feed overrides/, never the DB directly."""

    __tablename__ = "review_queue"

    review_id: Mapped[int] = mapped_column(BigInteger, Identity(always=False), primary_key=True)
    raw_name: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    source_filing_url: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("''"))
    owner_id: Mapped[Optional[uuid.UUID]] = mapped_column(  # the filer the name was listed under
        ForeignKey("entity.entity_id", ondelete="CASCADE"), index=True
    )
    suggested_entity_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        ForeignKey("entity.entity_id", ondelete="SET NULL")
    )
    score: Mapped[Optional[Decimal]] = mapped_column(Numeric(4, 3))
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'pending'"))
    context: Mapped[Optional[dict]] = mapped_column(JSONB)  # e.g. {"jurisdiction": "Germany"}
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        CheckConstraint(_in("status", ReviewStatus), name="status"),
        CheckConstraint("score IS NULL OR score BETWEEN 0 AND 1", name="score"),
        UniqueConstraint("source", "owner_id", "raw_name", "source_filing_url", name="natural_key"),
        Index("ix_review_queue_status", "status"),
    )
