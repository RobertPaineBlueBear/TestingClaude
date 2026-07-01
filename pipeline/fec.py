"""Phase 1: pull 2026 candidates from the FEC 'openFEC' API.

Docs: https://api.open.fec.gov/developers/
Endpoint used: /v1/candidates/search/?election_year=2026&office=H|S

DEMO_KEY works but is rate-limited (30 req/hr, 50/day). Set DATA_GOV_API_KEY
env var for a real key (https://api.data.gov/signup/).
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from typing import Iterable, Iterator

import requests

from pipeline.db import connect

API_BASE = "https://api.open.fec.gov/v1"
UA = "us2026-animal-welfare-research/0.1 (contact: repo owner)"


def _key() -> str:
    return os.environ.get("DATA_GOV_API_KEY") or os.environ.get("FEC_API_KEY") or "DEMO_KEY"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _get(path: str, params: dict) -> dict:
    params = {**params, "api_key": _key()}
    for attempt in range(5):
        r = requests.get(
            f"{API_BASE}{path}",
            params=params,
            headers={"User-Agent": UA, "Accept": "application/json"},
            timeout=30,
        )
        if r.status_code == 429:
            wait = 2 ** attempt
            print(f"[fec] 429 rate-limited; sleeping {wait}s")
            time.sleep(wait)
            continue
        if r.status_code >= 500:
            wait = 2 ** attempt
            print(f"[fec] {r.status_code}; retry in {wait}s")
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"FEC API repeated failure for {path} {params}")


def iter_candidates(state: str | None = None, office: str = "H", election_year: int = 2026) -> Iterator[dict]:
    """Paginate through FEC /candidates/search/.

    state: two-letter USPS or None for national
    office: 'H' (House), 'S' (Senate), 'P' (President)
    """
    page = 1
    per_page = 100
    while True:
        params = {
            "election_year": election_year,
            "office": office,
            "candidate_status": "C",   # 'C' = current statutory candidate
            "per_page": per_page,
            "page": page,
            "sort": "name",
        }
        if state:
            params["state"] = state
        data = _get("/candidates/search/", params)
        results = data.get("results", [])
        if not results:
            return
        for row in results:
            yield row
        pag = data.get("pagination", {})
        pages = pag.get("pages") or 1
        if page >= pages:
            return
        page += 1
        time.sleep(0.35)   # polite pacing even with a real key


def _pick_website(rec: dict) -> str | None:
    # candidate/search doesn't reliably return a website; leave as None
    # (Phase 3 will resolve campaign URLs.) But if it ever appears, capture it.
    for k in ("website", "url", "candidate_url"):
        v = rec.get(k)
        if isinstance(v, str) and v.startswith("http"):
            return v
    return None


def _party(rec: dict) -> str | None:
    return rec.get("party_full") or rec.get("party") or None


def _district(rec: dict, office: str) -> str | None:
    if office != "H":
        return None
    d = rec.get("district") or rec.get("district_number")
    if d is None:
        return None
    try:
        return f"{int(d):02d}"
    except (TypeError, ValueError):
        return str(d)


def _state(rec: dict) -> str | None:
    st = rec.get("state") or rec.get("office_state")
    return st.upper() if isinstance(st, str) else None


def load_state(state: str, offices: Iterable[str] = ("H", "S"), election_year: int = 2026) -> dict:
    """Insert candidates for a single state; return counts."""
    inserted = 0
    skipped = 0
    seen_fec_ids: set[str] = set()
    now = _now()
    source_base = f"{API_BASE}/candidates/search/?election_year={election_year}"

    with connect() as conn:
        conn.execute(
            "INSERT INTO run_log(phase,scope,started_at,status) VALUES(?,?,?,?)",
            ("phase1_fec", state, now, "running"),
        )
        run_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.commit()

        for office in offices:
            for rec in iter_candidates(state=state, office=office, election_year=election_year):
                fec_id = rec.get("candidate_id")
                if not fec_id or fec_id in seen_fec_ids:
                    continue
                seen_fec_ids.add(fec_id)

                st = _state(rec) or state
                office_letter = rec.get("office") or office

                row = (
                    rec.get("name") or "",
                    _party(rec),
                    st,
                    _district(rec, office_letter),
                    office_letter,
                    "federal",
                    fec_id,
                    _pick_website(rec),
                    f"{source_base}&office={office}&state={state}",
                    now,
                )
                try:
                    conn.execute(
                        """INSERT INTO candidates
                           (name,party,state,district,office,level,fec_id,website_url,source,retrieved_at)
                           VALUES (?,?,?,?,?,?,?,?,?,?)""",
                        row,
                    )
                    inserted += 1
                except Exception as e:
                    # UNIQUE fec_id collision or bad data → skip, do not abort the run
                    skipped += 1
                    conn.execute(
                        "INSERT INTO review_queue(table_name,row_id,reason,payload,created_at) VALUES(?,?,?,?,?)",
                        ("candidates", None, f"insert failed: {e}", str(row), now),
                    )
            conn.commit()

        conn.execute(
            "UPDATE run_log SET ended_at=?, status=?, notes=? WHERE id=?",
            (_now(), "ok", f"inserted={inserted} skipped={skipped}", run_id),
        )
        conn.commit()

    return {"state": state, "inserted": inserted, "skipped": skipped}
