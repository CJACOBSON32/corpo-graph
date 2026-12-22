"""Throttled HTTP client that implements the raw/ layer: every response is archived untouched
under raw/<source>/<date>/..., and every request is appended to raw/fetch_log.jsonl.

EDGAR filings are immutable (accession number = permanent URL), so those are cached once and
reused. Mutable sources (company_tickers.json, submissions, companyfacts, prices) are archived
per day.
"""
from __future__ import annotations

import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import requests

IMMUTABLE_RE = re.compile(r"^/Archives/edgar/data/")


class FetchError(RuntimeError):
    def __init__(self, msg: str, status: int | None = None):
        super().__init__(msg)
        self.status = status


class EdgarClient:
    def __init__(self, user_agent: str, raw_dir: str | Path = "raw", min_interval: float = 0.15,
                 session: requests.Session | None = None):
        if "@" not in user_agent:
            raise ValueError('SEC requires a User-Agent like "Your Name you@example.com"')
        self.user_agent = user_agent
        self.raw_dir = Path(raw_dir)
        self.min_interval = min_interval
        self.session = session or requests.Session()
        self._last = 0.0

    # -- public ---------------------------------------------------------------------------
    def get_json(self, url: str, source: str = "edgar"):
        return json.loads(self._get(url, source))

    def get_text(self, url: str, source: str = "edgar") -> str:
        return self._get(url, source).decode("utf-8", errors="replace")

    # -- internals ------------------------------------------------------------------------
    def _archive_path(self, url: str, source: str) -> tuple[Path, bool]:
        u = urlparse(url)
        safe = re.sub(r"[^A-Za-z0-9._/-]+", "_", (u.path.strip("/") + ("_" + u.query if u.query else "")))
        immutable = bool(IMMUTABLE_RE.match(u.path))
        day = "immutable" if immutable else datetime.now(timezone.utc).strftime("%Y-%m-%d")
        return self.raw_dir / source / day / u.netloc / safe[-180:], immutable

    def _get(self, url: str, source: str) -> bytes:
        path, _ = self._archive_path(url, source)
        if path.exists():  # same-day re-run, or an immutable filing already fetched
            return path.read_bytes()

        headers = {"User-Agent": self.user_agent, "Accept-Encoding": "gzip, deflate"}
        last_err = None
        for attempt in range(4):
            wait = self.min_interval - (time.monotonic() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            try:
                r = self.session.get(url, headers=headers, timeout=30)
            except requests.RequestException as e:
                last_err = e
                time.sleep(2 ** attempt)
                continue
            self._log(url, r.status_code, path if r.ok else None)
            if r.status_code in (429, 500, 502, 503, 504):
                last_err = FetchError(f"{r.status_code} for {url}")
                time.sleep(2 ** attempt * 2)
                continue
            if not r.ok:
                raise FetchError(f"{r.status_code} for {url}", r.status_code)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(r.content)
            return r.content
        raise FetchError(f"giving up on {url}: {last_err}")

    def _log(self, url: str, status: int, path: Path | None) -> None:
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        rec = {"url": url, "ts": datetime.now(timezone.utc).isoformat(), "status": status,
               "path": str(path) if path else None}
        with open(self.raw_dir / "fetch_log.jsonl", "a") as f:
            f.write(json.dumps(rec) + "\n")
