"""Phase 1 (offline variant): load candidates from FEC bulk files.

Files (pipe-delimited, no header) from https://www.fec.gov/data/browse-data/?tab=bulk-data
  cn.txt   -- Candidate master (2025-2026 cycle)
  ccl.txt  -- Candidate-committee linkages (2025-2026 cycle)

Column layouts:
  https://www.fec.gov/campaign-finance-data/candidate-master-file-description/
  https://www.fec.gov/campaign-finance-data/candidate-committee-linkage-file-description/
"""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from pipeline.db import connect

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
CN_PATH  = RAW_DIR / "cn.txt"
CCL_PATH = RAW_DIR / "ccl.txt"

CN_COLS = [
    "CAND_ID", "CAND_NAME", "CAND_PTY_AFFILIATION", "CAND_ELECTION_YR",
    "CAND_OFFICE_ST", "CAND_OFFICE", "CAND_OFFICE_DISTRICT", "CAND_ICI",
    "CAND_STATUS", "CAND_PCC", "CAND_ST1", "CAND_ST2", "CAND_CITY",
    "CAND_ST", "CAND_ZIP",
]

CCL_COLS = [
    "CAND_ID", "CAND_ELECTION_YR", "FEC_ELECTION_YR",
    "CMTE_ID", "CMTE_TP", "CMTE_DSGN", "LINKAGE_ID",
]

# CAND_STATUS values we accept as "a real 2026 candidate":
#   C = statutory candidate (has crossed the $5000 threshold)
#   F = statutory candidate for future election
#   N = not yet a statutory candidate — still a filer, worth capturing
# We skip:
#   P = prior-cycle candidate (should be filtered by year anyway)
ACCEPT_STATUS = {"C", "F", "N"}

# Party normalization for the most common raw values.
PARTY_MAP = {
    # Majors + common
    "REP": "Republican", "GOP": "Republican", "RNC": "Republican",
    "DEM": "Democratic", "DFL": "Democratic-Farmer-Labor",
    "IND": "Independent", "IDP": "Independence Party",
    "LIB": "Libertarian", "GRE": "Green", "CON": "Constitution",
    # No-party variants
    "NPA": "No Party Affiliation", "NNE": "Nonpartisan",
    "NOP": "No Party", "NON": None, "N": None,
    # Explicit unknowns/other
    "UN":  "Unknown", "UNK": None, "OTH": "Other", "": None,
    # Minor / state / write-in codes seen in FEC data
    "AIP": "American Independent", "IAP": "Independent American",
    "AIC": "America's Independent", "UNI": "Unity",
    "SLP": "Socialist Labor", "UST": "US Taxpayers", "US": "US",
    "W":   "Write-in / Working Families",
    "FWD": "Forward", "FED": "Federalist",
}

import re

_NAME_PHONE_RE = re.compile(r"\b\d{7,}\b")
# A "party" value that starts with a digit is a data-corruption signal
# (district number leaking into the party column), not a real party.
_PARTY_DIGIT_RE = re.compile(r"^\d")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _read_cn(path: Path = CN_PATH):
    with path.open("r", encoding="latin-1", newline="") as f:
        reader = csv.reader(f, delimiter="|", quoting=csv.QUOTE_NONE)
        for row in reader:
            # cn.txt has 15 fields; pad if truncated (some rows lack trailing zip)
            row = row + [""] * (len(CN_COLS) - len(row))
            yield dict(zip(CN_COLS, row))


def _read_ccl(path: Path = CCL_PATH):
    with path.open("r", encoding="latin-1", newline="") as f:
        reader = csv.reader(f, delimiter="|", quoting=csv.QUOTE_NONE)
        for row in reader:
            row = row + [""] * (len(CCL_COLS) - len(row))
            yield dict(zip(CCL_COLS, row))


def _normalize_district(office: str, district: str) -> str | None:
    if office != "H":
        return None
    d = (district or "").strip()
    if not d:
        return None
    try:
        return f"{int(d):02d}"
    except ValueError:
        return d


def _normalize_party(raw: str | None) -> str | None:
    if raw is None:
        return None
    key = raw.strip().upper()
    return PARTY_MAP.get(key, raw.strip() or None)


def _sort_key_name(raw: str) -> str:
    # Names come as "LAST, FIRST MIDDLE [SUFFIX]". Keep raw for search/display,
    # but normalize interior whitespace.
    return " ".join(raw.split()).strip()


def load_from_bulk(
    states: Iterable[str] | None = None,
    election_year: int = 2026,
    cn_path: Path = CN_PATH,
    ccl_path: Path = CCL_PATH,
) -> dict:
    """Load 2026 House + Senate candidates from FEC bulk files.

    states: iterable of USPS codes; None loads all.
    Returns counts dict.
    """
    state_filter = {s.upper() for s in states} if states else None
    source_page = "https://www.fec.gov/data/browse-data/?tab=bulk-data (cn26.zip)"
    now = _now()

    inserted = 0
    skipped_year = 0
    skipped_status = 0
    skipped_state = 0
    skipped_office = 0
    duplicate = 0
    errors = 0

    with connect() as conn:
        conn.execute(
            "INSERT INTO run_log(phase,scope,started_at,status) VALUES(?,?,?,?)",
            ("phase1_fec_bulk", ",".join(sorted(state_filter)) if state_filter else "ALL", now, "running"),
        )
        run_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]

        # 1. Preload principal-campaign-committee (PCC) linkages for the 2026 cycle,
        #    so we can attach the PCC id to each candidate even when cn.CAND_PCC is blank.
        pcc_by_cand: dict[str, str] = {}
        for lnk in _read_ccl(ccl_path):
            if lnk.get("CAND_ELECTION_YR") != str(election_year):
                continue
            if lnk.get("CMTE_DSGN") == "P":
                pcc_by_cand.setdefault(lnk["CAND_ID"], lnk["CMTE_ID"])

        # 2. Walk cn.txt.
        for rec in _read_cn(cn_path):
            try:
                if rec["CAND_ELECTION_YR"] != str(election_year):
                    skipped_year += 1
                    continue
                if rec["CAND_STATUS"] not in ACCEPT_STATUS:
                    skipped_status += 1
                    continue
                office = rec["CAND_OFFICE"]
                if office not in ("H", "S"):
                    skipped_office += 1
                    continue
                state = (rec["CAND_OFFICE_ST"] or "").upper()
                if state_filter and state not in state_filter:
                    skipped_state += 1
                    continue

                fec_id = rec["CAND_ID"]
                if not fec_id:
                    errors += 1
                    continue

                row = (
                    _sort_key_name(rec["CAND_NAME"]),
                    _normalize_party(rec["CAND_PTY_AFFILIATION"]),
                    state,
                    _normalize_district(office, rec["CAND_OFFICE_DISTRICT"]),
                    office,
                    "federal",
                    fec_id,
                    None,                        # website unknown from bulk file
                    source_page,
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
                    # Almost always a UNIQUE(fec_id) collision when re-running for
                    # overlapping states. Count as duplicate, don't raise.
                    msg = str(e)
                    if "UNIQUE" in msg or "unique" in msg:
                        duplicate += 1
                    else:
                        errors += 1
                        conn.execute(
                            "INSERT INTO review_queue(table_name,row_id,reason,payload,created_at) VALUES(?,?,?,?,?)",
                            ("candidates", None, f"insert failed: {e}", str(row), now),
                        )
            except Exception as e:
                errors += 1
                conn.execute(
                    "INSERT INTO review_queue(table_name,row_id,reason,payload,created_at) VALUES(?,?,?,?,?)",
                    ("candidates", None, f"row parse failed: {e}", str(rec), now),
                )

        # 3. QA sweep: flag structural oddities to review_queue rather than silently
        #    accepting them. House candidates without a district, names with embedded
        #    digit runs (phone numbers, IDs), and unmapped party strings.
        qa_now = _now()
        qa_flags = 0
        cursor = conn.execute(
            "SELECT id, name, party, office, district, state, fec_id FROM candidates "
            "WHERE retrieved_at = ?",
            (now,),
        )
        for row in cursor.fetchall():
            reasons = []
            if row["office"] == "H" and not row["district"]:
                reasons.append("House candidate with no district")
            if row["name"] and _NAME_PHONE_RE.search(row["name"]):
                reasons.append("digit run in name (likely phone/ID contamination)")
            # Only flag party values that look like clear corruption (digits, empty).
            # Unknown alphabetical codes are almost always legitimate minor parties.
            if row["party"] and _PARTY_DIGIT_RE.match(row["party"]):
                reasons.append(f"party field is numeric ('{row['party']}') — likely district leaked into party column")
            if reasons:
                conn.execute(
                    "INSERT INTO review_queue(table_name,row_id,reason,payload,created_at) "
                    "VALUES(?,?,?,?,?)",
                    (
                        "candidates",
                        row["id"],
                        "; ".join(reasons),
                        f"{row['fec_id']} {row['name']} {row['state']}-{row['district']} {row['office']}",
                        qa_now,
                    ),
                )
                qa_flags += 1

        # 4. Fill in FEC IDs of principal campaign committees where we have them.
        #    We store this on candidates.website_url? No — it's a committee id, not a URL.
        #    We'll expose it via a separate table only if Phase 3 needs it. For now we
        #    stash counts in run_log notes so we know the linkage is present in memory.

        notes = (
            f"inserted={inserted} skipped_year={skipped_year} "
            f"skipped_status={skipped_status} skipped_office={skipped_office} "
            f"skipped_state={skipped_state} duplicate={duplicate} errors={errors} "
            f"pcc_links_available={len(pcc_by_cand)} qa_flags={qa_flags}"
        )
        conn.execute(
            "UPDATE run_log SET ended_at=?, status=?, notes=? WHERE id=?",
            (_now(), "ok", notes, run_id),
        )
        conn.commit()

    return {
        "inserted": inserted,
        "duplicate": duplicate,
        "skipped_year": skipped_year,
        "skipped_status": skipped_status,
        "skipped_office": skipped_office,
        "skipped_state": skipped_state,
        "errors": errors,
        "pcc_links_available": len(pcc_by_cand),
        "qa_flags": qa_flags,
    }
