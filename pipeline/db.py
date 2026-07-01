"""SQLite schema + connection helpers.

Every non-null claim about a candidate must carry (source_url, retrieved_at).
Ambiguous rows go to review_queue rather than being silently resolved.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "candidates.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS candidates (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT    NOT NULL,
    party         TEXT,
    state         TEXT    NOT NULL,
    district      TEXT,
    office        TEXT    NOT NULL,       -- 'H','S','P','Governor', etc.
    level         TEXT    NOT NULL,       -- 'federal','statewide','state_legislature'
    fec_id        TEXT    UNIQUE,
    website_url   TEXT,
    source        TEXT    NOT NULL,       -- URL of the record we pulled from
    retrieved_at  TEXT    NOT NULL        -- ISO-8601 UTC
);
CREATE INDEX IF NOT EXISTS ix_cand_state  ON candidates(state);
CREATE INDEX IF NOT EXISTS ix_cand_office ON candidates(office);
CREATE INDEX IF NOT EXISTS ix_cand_name   ON candidates(name);

CREATE TABLE IF NOT EXISTS endorsements (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_id      INTEGER REFERENCES candidates(id),
    org               TEXT    NOT NULL,
    listed_name       TEXT    NOT NULL,
    listed_state      TEXT,
    listed_office     TEXT,
    match_confidence  REAL,               -- 0..100 rapidfuzz score
    url               TEXT    NOT NULL,
    retrieved_at      TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_endo_cand ON endorsements(candidate_id);
CREATE INDEX IF NOT EXISTS ix_endo_org  ON endorsements(org);

CREATE TABLE IF NOT EXISTS issues_pages (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_id   INTEGER REFERENCES candidates(id),
    page_url       TEXT NOT NULL,
    classification TEXT CHECK(classification IN ('yes','no','ambiguous')),
    summary        TEXT,
    snippet        TEXT,                  -- <=50 words of matched text
    retrieved_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_ip_cand ON issues_pages(candidate_id);

CREATE TABLE IF NOT EXISTS diet_status (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_id INTEGER REFERENCES candidates(id),
    status       TEXT CHECK(status IN ('vegetarian','vegan','no','unknown')) NOT NULL,
    source_url   TEXT,
    quote        TEXT,
    retrieved_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_diet_cand ON diet_status(candidate_id);

CREATE TABLE IF NOT EXISTS review_queue (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name   TEXT NOT NULL,
    row_id       INTEGER,
    reason       TEXT NOT NULL,
    payload      TEXT,                    -- optional JSON blob
    created_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS run_log (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    phase        TEXT NOT NULL,
    scope        TEXT,                    -- e.g. 'OR' or 'ALL'
    started_at   TEXT NOT NULL,
    ended_at     TEXT,
    status       TEXT,                    -- 'ok','partial','error'
    notes        TEXT
);

CREATE VIEW IF NOT EXISTS candidate_animal_profile AS
SELECT
    c.id, c.name, c.party, c.state, c.district, c.office, c.level,
    c.website_url, c.fec_id,
    (SELECT COUNT(*) FROM endorsements e WHERE e.candidate_id = c.id) AS n_endorsements,
    (SELECT GROUP_CONCAT(DISTINCT e.org)
       FROM endorsements e WHERE e.candidate_id = c.id) AS endorsing_orgs,
    (SELECT MAX(CASE WHEN ip.classification = 'yes' THEN 1 ELSE 0 END)
       FROM issues_pages ip WHERE ip.candidate_id = c.id) AS has_animal_issues_page,
    (SELECT ip.page_url FROM issues_pages ip
      WHERE ip.candidate_id = c.id AND ip.classification = 'yes'
      LIMIT 1) AS animal_issues_page_url,
    ds.status  AS diet_status,
    ds.source_url AS diet_source
FROM candidates c
LEFT JOIN diet_status ds ON ds.candidate_id = c.id;
"""


def connect(db_path: Path | str = DB_PATH) -> sqlite3.Connection:
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.row_factory = sqlite3.Row
    return conn


def init(db_path: Path | str = DB_PATH) -> None:
    with connect(db_path) as conn:
        conn.executescript(SCHEMA)
        conn.commit()


if __name__ == "__main__":
    init()
    print(f"Initialized {DB_PATH}")
