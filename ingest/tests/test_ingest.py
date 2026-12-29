"""Offline end-to-end test: schema creation + MVP ingestion against a throwaway PostgreSQL DB.

    pytest -q test_ingest.py

Uses the server from .env with a separate database, og_test (or TEST_DATABASE_URL if set). It is created before and dropped after the run. All SEC/Stooq data is
SYNTHETIC (fake companies, fake CIKs): SEC is not reachable from the dev sandbox, so this tests the
code paths, not the real response formats (see UNVERIFIED items in architecture.md).
"""
import json
import os
from decimal import Decimal

import pytest
from sqlalchemy import func, inspect, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

import ingest_mvp as im
from create_db import create_database, create_tables, drop_database
from db import get_engine, get_url
from edgar_client import FetchError
from models import Entity, EntityName, Identifier, OwnershipEdge, ReviewQueue, ValuationSnapshot
from names import normalize_name

TEST_URL = os.environ.get("TEST_DATABASE_URL") or (
    make_url(get_url()).set(database="og_test").render_as_string(hide_password=False))


# ------------------------------------------------------------------ synthetic SEC world
def _sub(name, state, forms, former=None):
    return {
        "name": name, "stateOfIncorporation": state, "formerNames": former or [],
        "filings": {"recent": {
            "accessionNumber": [f"0001000000-24-00000{i}" for i in range(len(forms))],
            "form": forms,
            "filingDate": ["2024-11-01"] * len(forms),
            "reportDate": ["2024-09-30"] * len(forms),
        }},
    }


def _index_html(cik, acc):
    nodash = acc.replace("-", "")
    return f"""<table class="tableFile" summary="Document Format Files">
      <tr><th>Seq</th><th>Description</th><th>Document</th><th>Type</th><th>Size</th></tr>
      <tr><td>1</td><td>10-K</td><td><a href="/ix?doc=/Archives/edgar/data/{cik}/{nodash}/main10k.htm">main10k.htm</a></td><td>10-K</td><td>1</td></tr>
      <tr><td>2</td><td>Subs</td><td><a href="/Archives/edgar/data/{cik}/{nodash}/ex21.htm">ex21.htm</a></td><td>EX-21.1</td><td>1</td></tr>
    </table>"""


EX21_ACME = """<html><body><table>
  <tr><td>Exhibit 21.1</td></tr>
  <tr><td>Name of Subsidiary</td><td>Jurisdiction of Incorporation</td></tr>
  <tr><td>Bravo Media Corporation</td><td>Delaware</td></tr>
  <tr><td>Charlie Studios LLC</td><td>Delaware</td></tr>
  <tr><td>Acme Europe GmbH</td><td>Germany</td></tr>
  <tr><td>Delta Holdings</td><td>Nevada</td></tr>
  <tr><td>Acme Europe GmbH</td><td>Germany</td></tr>
</table></body></html>"""

EX21_BRAVO_TEXT = """<html><body><p>Subsidiaries of Bravo Media Corp.</p>
  <p>Bravo Studios Ltd.&nbsp;&nbsp;&nbsp;&nbsp;United Kingdom</p></body></html>"""

CSV_HDR = "Symbol,Date,Time,Open,High,Low,Close,Volume\n"


def build_world():
    A, B, C = "0001000000-24-000001", "0001000000-24-000011", "0001000000-24-000021"
    base = "https://www.sec.gov/Archives/edgar/data"
    w = {
        im.TICKERS_URL: {str(i): {"cik_str": c, "ticker": t, "title": n} for i, (c, t, n) in enumerate([
            (1000001, "ACME", "Acme Holdings Inc."), (1000001, "ACMEB", "Acme Holdings Inc."),
            (1000002, "BRVO", "Bravo Media Corp."), (1000003, "CHRL", "Charlie Studios, Inc."),
            (1000004, "DLTA", "Delta Holdings Inc."), (1000005, "DLTB", "Delta Holdings LLC"),
        ])},
        im.SUBMISSIONS_URL.format(cik=1000001): _sub(
            "ACME HOLDINGS INC", "DE", ["10-Q", "10-K"],
            former=[{"name": "Acme Corp", "from": "1999-01-01T00:00:00.000Z", "to": "2010-05-01T00:00:00.000Z"}]),
        im.SUBMISSIONS_URL.format(cik=1000002): _sub("Bravo Media Corp.", "DE", ["10-K"]),
        im.SUBMISSIONS_URL.format(cik=1000003): _sub("Charlie Studios, Inc.", "NV", ["10-Q"]),  # no 10-K
        im.SUBMISSIONS_URL.format(cik=1000004): _sub("Delta Holdings Inc.", "DE", ["10-Q"]),
        im.SUBMISSIONS_URL.format(cik=1000005): _sub("Delta Holdings LLC", "DE", ["10-Q"]),
        # ACME's 10-K is the 2nd entry (index 1) -> accession ...-000001; Bravo's is index 0 -> ...-000000
        f"{base}/1000001/{'0001000000-24-000001'.replace('-', '')}/0001000000-24-000001-index.htm": _index_html(1000001, "0001000000-24-000001"),
        f"{base}/1000001/{'0001000000-24-000001'.replace('-', '')}/ex21.htm": EX21_ACME,
        f"{base}/1000002/{'0001000000-24-000000'.replace('-', '')}/0001000000-24-000000-index.htm": _index_html(1000002, "0001000000-24-000000"),
        f"{base}/1000002/{'0001000000-24-000000'.replace('-', '')}/ex21.htm": EX21_BRAVO_TEXT,
        # valuation
        im.FACTS_URL.format(cik=1000001): {"facts": {"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [
            {"end": "2024-01-15", "filed": "2024-02-01", "val": 1000},
            {"end": "2024-10-15", "filed": "2024-11-01", "val": 2000}]}}}}},
        im.FACTS_URL.format(cik=1000002): {"facts": {"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [
            {"end": "2024-10-15", "filed": "2024-11-01", "val": 500},
            {"end": "2024-10-15", "filed": "2024-11-01", "val": 700}]}}}}},  # two classes -> skipped
        im.FACTS_URL.format(cik=1000003): {"facts": {"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [
            {"end": "2024-10-15", "filed": "2024-11-01", "val": 100}]}}}}},
        im.STOOQ_URL.format(sym="acme"): CSV_HDR + "ACME.US,2025-12-12,22:00:09,10,11,9,10.5,100\n",
        im.STOOQ_URL.format(sym="chrl"): CSV_HDR + "CHRL.US,N/D,N/D,N/D,N/D,N/D,N/D,N/D\n",
    }
    return w


class FakeClient:
    def __init__(self, world):
        self.world, self.calls = world, []

    def _get(self, url):
        self.calls.append(url)
        if url not in self.world:
            raise FetchError(f"404 for {url}", 404)
        return self.world[url]

    def get_json(self, url, source="edgar"):
        v = self._get(url)
        return json.loads(v) if isinstance(v, str) else v

    def get_text(self, url, source="edgar"):
        return self._get(url)


# ------------------------------------------------------------------ fixtures
@pytest.fixture(scope="module")
def engine():
    url = make_url(TEST_URL)
    drop_database(url)
    create_database(url)
    eng = get_engine(TEST_URL)
    create_tables(eng)
    yield eng
    eng.dispose()
    drop_database(url)


@pytest.fixture(scope="module")
def stats(engine):
    client = FakeClient(build_world())
    companies = im.select_slice(client, limit=10)
    return im.run(engine, client, companies, ex21=True, valuation=True)


# ------------------------------------------------------------------ schema
def test_schema_tables_and_indexes(engine):
    insp = inspect(engine)
    assert {"entity", "entity_name", "identifier", "ownership_edge", "valuation_snapshot", "review_queue"} <= set(insp.get_table_names())
    idx = {i["name"] for i in insp.get_indexes("ownership_edge")}
    assert {"ix_ownership_edge_owner", "ix_ownership_edge_owned"} <= idx
    assert insp.get_pk_constraint("entity_name")["constrained_columns"] == ["entity_id", "name_norm", "name_type", "source"]
    assert insp.get_pk_constraint("identifier")["constrained_columns"] == ["id_type", "id_value"]


def test_constraints_reject_bad_rows(engine, stats):
    with Session(engine) as s:
        a, b = [r for r in s.scalars(select(Entity.entity_id).limit(2))]
    base = dict(owner_id=a, owned_id=b, edge_type="consolidates", source_filing_url="u", as_of_date="2024-01-01", confidence=0.5)
    for bad in (dict(edge_type="bogus"), dict(owned_id=a), dict(pct=101), dict(confidence=1.5), dict(instrument="swap")):
        with pytest.raises(IntegrityError), Session(engine) as s, s.begin():
            s.add(OwnershipEdge(**{**base, **bad}))
    with pytest.raises(IntegrityError), Session(engine) as s, s.begin():
        s.add(Entity(name="x", kind="alien"))


# ------------------------------------------------------------------ ingestion
def test_entities_and_identifiers(engine, stats):
    assert stats["entities_created"] == 5 and stats["errors"] == 0
    with Session(engine) as s:
        ids = {(i.id_type, i.id_value) for i in s.scalars(select(Identifier))}
        assert ("CIK", "0001000001") in ids and ("TICKER", "ACMEB") in ids  # both share-class tickers -> one entity
        acme = s.get(Entity, s.get(Identifier, ("CIK", "0001000001")).entity_id)
        assert (acme.name, acme.jurisdiction, acme.is_public) == ("ACME HOLDINGS INC", "DE", True)
        assert stats["no_10k"] == 3


def test_former_names(engine, stats):
    with Session(engine) as s:
        row = s.scalars(select(EntityName).where(EntityName.name_type == "former")).one()
        assert row.name_norm == "acme" and str(row.valid_to) == "2010-05-01"


def test_ex21_edges_and_review_queue(engine, stats):
    with Session(engine) as s:
        names = {e.entity_id: e.name for e in s.scalars(select(Entity))}
        edges = s.scalars(select(OwnershipEdge)).all()
        got = {(names[e.owner_id], names[e.owned_id]) for e in edges}
        assert got == {("ACME HOLDINGS INC", "Bravo Media Corp."), ("ACME HOLDINGS INC", "Charlie Studios, Inc.")}
        assert all(e.edge_type == "consolidates" and e.confidence == Decimal("0.6") and e.pct is None
                   and str(e.as_of_date) == "2024-09-30" and e.source_filing_url.endswith("/ex21.htm") for e in edges)

        q = {r.raw_name: r for r in s.scalars(select(ReviewQueue))}
        assert set(q) == {"Acme Europe GmbH", "Delta Holdings", "Bravo Studios Ltd."}  # dup GmbH row collapsed
        assert q["Acme Europe GmbH"].context["jurisdiction"] == "Germany"
        assert len(q["Delta Holdings"].context["ambiguous_candidates"]) == 2  # Inc. vs LLC: never auto-matched
        assert q["Bravo Studios Ltd."].context["jurisdiction"] == "United Kingdom"  # plain-text fallback parser
        assert all(r.status == "pending" and r.suggested_entity_id is None for r in q.values())
        # name matching must never create entities
        assert s.scalar(select(func.count()).select_from(Entity)) == 5


def test_valuation(engine, stats):
    with Session(engine) as s:
        v = s.scalars(select(ValuationSnapshot)).one()
        assert (v.share_class, v.valuation_basis, v.shares_outstanding, v.price, v.market_cap) == \
               ("ALL", "market", Decimal("2000"), Decimal("10.5"), Decimal("21000"))
    assert stats["valuations"] == 1 and stats["valuation_skipped_shares"] == 1 and stats["valuation_skipped_price"] == 1
    assert stats["valuation_skipped_no_facts"] == 2


def test_rerun_is_idempotent(engine, stats):
    def counts():
        with Session(engine) as s:
            return [s.scalar(select(func.count()).select_from(m)) for m in
                    (Entity, EntityName, Identifier, OwnershipEdge, ReviewQueue, ValuationSnapshot)]
    before = counts()
    client = FakeClient(build_world())
    again = im.run(engine, client, im.select_slice(client, limit=10), ex21=True, valuation=True)
    assert counts() == before
    assert again["entities_created"] == 0 and again["entities_existing"] == 5


def test_missing_filing_is_logged_not_fatal(engine):
    w = build_world()
    del w[im.SUBMISSIONS_URL.format(cik=1000003)]
    client = FakeClient(w)
    st = im.run(engine, client, im.select_slice(client, tickers=["CHRL", "BRVO"]), ex21=False)
    assert st["errors"] == 1 and st["entities_existing"] == 1


# ------------------------------------------------------------------ units
def test_normalize_name():
    assert normalize_name("Home Box Office, Inc.") == "home box office"
    assert normalize_name("The Walt Disney Company") == "walt disney"
    assert normalize_name("AT&T Inc.") == "at and t"
    assert normalize_name("Nestlé S.A.") == "nestle"
    assert normalize_name("Inc.") == "inc"  # never normalise to empty
    assert normalize_name("Acme Holdings Inc.") == "acme holdings"
