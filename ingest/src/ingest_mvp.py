"""MVP ingestion: EDGAR public-company slice -> ENTITY / ENTITY_NAME / IDENTIFIER /
OWNERSHIP_EDGE (consolidates, from Exhibit 21) / REVIEW_QUEUE / VALUATION_SNAPSHOT.

    cp .env-example .env                                     # then fill it in
    docker compose up -d --wait                              # local PostgreSQL
    python create_db.py
    python ingest_mvp.py --tickers AAPL,MSFT,GOOGL,BRK-B     # a hand-picked slice
    python ingest_mvp.py --limit 25 --valuation              # first 25 filers + market cap (Stooq)

Two passes, so Ex.21 names can match companies from the whole slice regardless of order:
  1. company_tickers.json + submissions JSON -> entities, ids, names, jurisdiction, latest 10-K
  2. latest 10-K's Ex.21 -> edges (exact normalised-name match) or REVIEW_QUEUE; optional valuation

Rules enforced here (see architecture.md): name matches never create entities; an Ex.21 name that
matches exactly one existing company's legal name becomes a low-confidence `consolidates` edge,
everything else goes to REVIEW_QUEUE. Re-running is idempotent.

Not in the MVP: Parquet staging (raw/ archive is kept; load goes raw -> DB), GLEIF/OpenFIGI,
13D/G, 13F, Form 4, 20-F/Ex.8 for foreign issuers, overrides/ folder.
"""
from __future__ import annotations

import argparse
import logging
import os
import re
from collections import Counter
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from bs4 import BeautifulSoup
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from db import get_engine
from edgar_client import EdgarClient, FetchError
from models import (
    Entity, EntityName, Identifier, OwnershipEdge, ReviewQueue, ValuationSnapshot,
)
from names import normalize_name

log = logging.getLogger("ingest")

SEC = "https://www.sec.gov"
TICKERS_URL = f"{SEC}/files/company_tickers.json"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
STOOQ_URL = "https://stooq.com/q/l/?s={sym}.us&f=sd2t2ohlcv&h&e=csv"  # terms unverified: testing only

EX21_NAME_CONFIDENCE = Decimal("0.600")  # exact normalised-name match, no ID backing it
SOURCE_EDGAR = "edgar"
SOURCE_EX21 = "edgar_ex21"


# ------------------------------------------------------------------------------ helpers
def cik10(cik: int | str) -> str:
    return f"{int(cik):010d}"


def parse_date(s: str | None) -> date | None:
    if not s:
        return None
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


def parse_ex21(html: str) -> list[tuple[str, str | None]]:
    """Extract (subsidiary name, jurisdiction|None) from an Exhibit 21 document.

    Ex.21 is unstructured: usually a 2-column HTML table, sometimes plain text lines. Indentation
    (which encodes the parent chain) is lost, so every name is treated as consolidated by the filer.
    """
    soup = BeautifulSoup(html, "lxml")
    for t in soup(["script", "style"]):
        t.decompose()

    rows: list[list[str]] = []
    for tr in soup.find_all("tr"):
        cells = [re.sub(r"\s+", " ", td.get_text(" ")).strip(" \xa0\t") for td in tr.find_all(["td", "th"])]
        cells = [c for c in cells if c and c not in {"-", "—", "–"}]
        if cells:
            rows.append(cells)
    if not rows:  # plain text / <p> / <br> layout
        for line in soup.get_text("\n").splitlines():
            parts = [p.strip() for p in re.split(r"\t|\s{3,}|\s[-–—]\s", line) if p.strip()]
            if parts:
                rows.append(parts)

    header = re.compile(
        r"subsidiar|jurisdiction|exhibit|incorporat|organi[sz]ed|name of|state or|^list of|registrant|"
        r"^percent|^country|^entity|^name$|^\(?[a-z]\)?$|as of|^page \d+|^\d+$", re.I)
    title_row = re.compile(r"^(list of )?subsidiaries\b|^exhibit\b|^significant subsidiaries", re.I)
    out, seen = [], set()
    for cells in rows:
        name = cells[0].strip(" ,;:*")
        jur = cells[1] if len(cells) > 1 else None
        if not (2 < len(name) <= 200) or not re.search(r"[A-Za-z]", name):
            continue
        if title_row.search(name):
            continue
        if header.search(name) and len(name.split()) <= 6 and not re.search(r"\b(inc|llc|ltd|corp|l\.?p|gmbh|plc|co)\b\.?$", name, re.I):
            continue
        if name.lower() in seen:
            continue
        seen.add(name.lower())
        out.append((name, jur))
    return out


def find_ex21_url(client: EdgarClient, cik: int, accession: str) -> str | None:
    nodash = accession.replace("-", "")
    idx = f"{SEC}/Archives/edgar/data/{int(cik)}/{nodash}/{accession}-index.htm"
    soup = BeautifulSoup(client.get_text(idx), "lxml")
    for tr in soup.select("table.tableFile tr"):
        tds = tr.find_all("td")
        if len(tds) >= 4 and tds[3].get_text(strip=True).upper().startswith("EX-21"):
            a = tds[2].find("a")
            if a and a.get("href"):
                href = a["href"]
                if "doc=" in href:  # inline-XBRL viewer link
                    href = href.split("doc=", 1)[1]
                return href if href.startswith("http") else SEC + href
    return None


# ------------------------------------------------------------------------------ upserts
def upsert_identifier(s: Session, entity_id, id_type: str, id_value: str, source: str, conf=1):
    s.execute(pg_insert(Identifier).values(
        id_type=id_type, id_value=id_value, entity_id=entity_id, source=source, match_confidence=conf
    ).on_conflict_do_nothing())  # never re-point an existing ID to a different entity


def upsert_name(s: Session, entity_id, name: str, name_type: str, source: str,
                valid_from: date | None = None, valid_to: date | None = None):
    stmt = pg_insert(EntityName).values(
        entity_id=entity_id, name=name, name_norm=normalize_name(name), name_type=name_type,
        source=source, valid_from=valid_from, valid_to=valid_to)
    s.execute(stmt.on_conflict_do_update(
        index_elements=["entity_id", "name_norm", "name_type", "source"],
        set_={"name": stmt.excluded.name, "valid_from": stmt.excluded.valid_from,
              "valid_to": stmt.excluded.valid_to}))


def get_or_create_company(s: Session, cik: int, title: str, tickers: list[str]):
    ident = s.get(Identifier, ("CIK", cik10(cik)))
    if ident:
        ent = s.get(Entity, ident.entity_id)
        created = False
    else:
        ent = Entity(name=title, kind="company", is_public=True)
        s.add(ent)
        s.flush()
        upsert_identifier(s, ent.entity_id, "CIK", cik10(cik), SOURCE_EDGAR)
        created = True
    for t in tickers:
        upsert_identifier(s, ent.entity_id, "TICKER", t.upper(), SOURCE_EDGAR)
    upsert_name(s, ent.entity_id, title, "legal", SOURCE_EDGAR)
    return ent, created


# ------------------------------------------------------------------------------ pass 1
def ingest_submissions(s: Session, client: EdgarClient, ent: Entity, cik: int) -> dict | None:
    """Enrich entity from the submissions JSON; return the latest 10-K's metadata (or None)."""
    sub = client.get_json(SUBMISSIONS_URL.format(cik=cik))
    if sub.get("name"):
        ent.name = sub["name"]
        upsert_name(s, ent.entity_id, sub["name"], "legal", SOURCE_EDGAR)
    if sub.get("stateOfIncorporation"):
        ent.jurisdiction = sub["stateOfIncorporation"]  # EDGAR code, e.g. 'DE', 'E9' (Cayman)
    for fn in sub.get("formerNames") or []:  # field name UNVERIFIED in architecture.md
        if fn.get("name"):
            upsert_name(s, ent.entity_id, fn["name"], "former", SOURCE_EDGAR,
                        parse_date(fn.get("from")), parse_date(fn.get("to")))

    rec = sub.get("filings", {}).get("recent", {})
    for i, form in enumerate(rec.get("form", [])):  # arrays are newest-first
        if form == "10-K":
            return {"accession": rec["accessionNumber"][i],
                    "report_date": parse_date(rec.get("reportDate", [None] * (i + 1))[i]),
                    "filing_date": parse_date(rec["filingDate"][i])}
    return None


# ------------------------------------------------------------------------------ pass 2
def ingest_ex21(s: Session, client: EdgarClient, ent: Entity, cik: int, k10: dict) -> Counter:
    stats: Counter = Counter()
    url = find_ex21_url(client, cik, k10["accession"])
    if not url:
        stats["ex21_missing"] += 1
        return stats
    subs = parse_ex21(client.get_text(url))
    as_of = k10["report_date"] or k10["filing_date"]
    norms = {n: normalize_name(n) for n, _ in subs}

    found: dict[str, set] = {}
    q = (select(EntityName.name_norm, EntityName.entity_id)
         .join(Entity, Entity.entity_id == EntityName.entity_id)
         .where(EntityName.name_norm.in_(set(norms.values())), EntityName.name_type == "legal",
                Entity.kind == "company", EntityName.entity_id != ent.entity_id))
    for norm, eid in s.execute(q):
        found.setdefault(norm, set()).add(eid)

    edges, queue = [], []
    for name, jur in subs:
        hits = found.get(norms[name], set())
        if len(hits) == 1:
            edges.append(dict(owner_id=ent.entity_id, owned_id=next(iter(hits)), edge_type="consolidates",
                              source_filing_url=url, as_of_date=as_of, confidence=EX21_NAME_CONFIDENCE))
        else:
            ctx = {"jurisdiction": jur, "name_norm": norms[name], "accession": k10["accession"]}
            if hits:
                ctx["ambiguous_candidates"] = sorted(str(h) for h in hits)
            queue.append(dict(raw_name=name, source=SOURCE_EX21, source_filing_url=url,
                              owner_id=ent.entity_id, status="pending", context=ctx))
    if edges:
        s.execute(pg_insert(OwnershipEdge).values(edges).on_conflict_do_nothing(constraint="uq_ownership_edge_natural_key"))
    if queue:
        s.execute(pg_insert(ReviewQueue).values(queue).on_conflict_do_nothing(constraint="uq_review_queue_natural_key"))
    stats.update(ex21_names=len(subs), edges_matched=len(edges), review_queued=len(queue))
    return stats


def latest_shares(facts: dict) -> Decimal | None:
    """Latest dei shares outstanding. If one filing reports several different values on the latest
    date (multi-class issuer), return None: per-class mapping isn't built yet, and summing or
    picking one would give a wrong market cap."""
    rows = (facts.get("facts", {}).get("dei", {}).get("EntityCommonStockSharesOutstanding", {})
            .get("units", {}).get("shares", []))
    if not rows:
        return None
    last = max(rows, key=lambda r: (r.get("end", ""), r.get("filed", "")))
    same = {r["val"] for r in rows if r.get("end") == last.get("end") and r.get("filed") == last.get("filed")}
    return Decimal(str(same.pop())) if len(same) == 1 else None


def fetch_close(client: EdgarClient, ticker: str) -> tuple[date, Decimal, str] | None:
    url = STOOQ_URL.format(sym=ticker.lower().replace(".", "-"))
    lines = client.get_text(url, source="stooq").strip().splitlines()
    if len(lines) < 2:
        return None
    row = dict(zip(lines[0].split(","), lines[1].split(",")))
    try:
        return datetime.strptime(row["Date"], "%Y-%m-%d").date(), Decimal(row["Close"]), url
    except (KeyError, ValueError, InvalidOperation):
        return None  # 'N/D'


def ingest_valuation(s: Session, client: EdgarClient, ent: Entity, cik: int, ticker: str) -> Counter:
    try:
        facts = client.get_json(FACTS_URL.format(cik=cik))
    except FetchError as e:
        if e.status == 404:  # filer has no XBRL facts: normal, not an error
            return Counter(valuation_skipped_no_facts=1)
        raise
    shares = latest_shares(facts)
    if shares is None:
        return Counter(valuation_skipped_shares=1)
    px = fetch_close(client, ticker)
    if px is None:
        return Counter(valuation_skipped_price=1)
    as_of, price, url = px
    row = dict(entity_id=ent.entity_id, as_of_date=as_of, share_class="ALL", valuation_basis="market",
               shares_outstanding=shares, price=price, market_cap=shares * price, source_url=url)
    stmt = pg_insert(ValuationSnapshot).values(row)
    s.execute(stmt.on_conflict_do_update(
        index_elements=["entity_id", "as_of_date", "share_class", "valuation_basis"],
        set_={k: stmt.excluded[k] for k in ("shares_outstanding", "price", "market_cap", "source_url")}))
    return Counter(valuations=1)


# ------------------------------------------------------------------------------ driver
def select_slice(client: EdgarClient, tickers=None, ciks=None, limit=10) -> list[dict]:
    raw = client.get_json(TICKERS_URL)
    by_cik: dict[int, dict] = {}
    for r in raw.values():
        c = by_cik.setdefault(int(r["cik_str"]), {"cik": int(r["cik_str"]), "title": r["title"], "tickers": []})
        c["tickers"].append(r["ticker"])
    want_t = {t.upper() for t in tickers or []}
    want_c = {int(c) for c in ciks or []}
    if want_t or want_c:
        return [c for c in by_cik.values()
                if want_c & {c["cik"]} or want_t & {t.upper() for t in c["tickers"]}]
    return list(by_cik.values())[:limit]


def run(engine, client: EdgarClient, companies: list[dict], ex21: bool = True, valuation: bool = False) -> Counter:
    stats: Counter = Counter()
    pending: list[tuple[int, dict, dict | None]] = []

    for c in companies:  # pass 1
        try:
            with Session(engine) as s, s.begin():
                ent, created = get_or_create_company(s, c["cik"], c["title"], c["tickers"])
                k10 = ingest_submissions(s, client, ent, c["cik"])
                stats["entities_created" if created else "entities_existing"] += 1
                if not k10:
                    stats["no_10k"] += 1
                pending.append((ent.entity_id, c, k10))
        except FetchError as e:
            log.warning("pass1 %s: %s", c["title"], e)
            stats["errors"] += 1

    for entity_id, c, k10 in pending:  # pass 2
        try:
            with Session(engine) as s, s.begin():
                ent = s.get(Entity, entity_id)
                if ex21 and k10:
                    stats.update(ingest_ex21(s, client, ent, c["cik"], k10))
                if valuation and c["tickers"]:
                    stats.update(ingest_valuation(s, client, ent, c["cik"], c["tickers"][0]))
        except FetchError as e:
            log.warning("pass2 %s: %s", c["title"], e)
            stats["errors"] += 1
    return stats


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tickers", help="comma-separated, e.g. AAPL,MSFT")
    ap.add_argument("--ciks", help="comma-separated CIKs")
    ap.add_argument("--limit", type=int, default=10, help="first N filers when no tickers/ciks given")
    ap.add_argument("--valuation", action="store_true", help="also fetch shares x Stooq close (testing only)")
    ap.add_argument("--no-ex21", action="store_true")
    ap.add_argument("--url", help="SQLAlchemy URL (default: built from .env)")
    ap.add_argument("--raw-dir", default="raw")
    ap.add_argument("--user-agent", default=os.environ.get("SEC_USER_AGENT"))
    args = ap.parse_args(argv)
    if not args.user_agent:
        ap.error('set SEC_USER_AGENT in .env or pass --user-agent "Your Name you@example.com"')

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    client = EdgarClient(args.user_agent, args.raw_dir)
    companies = select_slice(
        client,
        [t for t in (args.tickers or "").split(",") if t],
        [c for c in (args.ciks or "").split(",") if c],
        args.limit,
    )
    log.info("slice: %d companies", len(companies))
    stats = run(get_engine(args.url), client, companies, ex21=not args.no_ex21, valuation=args.valuation)
    for k, v in sorted(stats.items()):
        print(f"{k:24s}{v}")
    return 1 if stats["errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
