#!/usr/bin/env python3
"""Pull FEC 2026 House+Senate candidates for one or more states.

Prefers the offline bulk loader when data/raw/cn.txt exists (avoids the API
entirely). Falls back to the openFEC API otherwise.

Usage:
    python scripts/pull_fec.py OR
    python scripts/pull_fec.py OR CA WA
    python scripts/pull_fec.py --all
    python scripts/pull_fec.py --api OR       # force API
"""
import argparse
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.db import init
from pipeline.fec_bulk import CN_PATH, load_from_bulk

STATES_50 = (
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS "
    "MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY"
).split()
STATES_TERR = "DC AS GU MP PR VI".split()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("states", nargs="*")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--with-territories", action="store_true")
    ap.add_argument("--api", action="store_true", help="force live API even if bulk present")
    args = ap.parse_args()

    if args.all:
        states = list(STATES_50) + (STATES_TERR if args.with_territories else [])
    else:
        states = [s.upper() for s in args.states] or ["OR"]

    init()

    if not args.api and CN_PATH.exists():
        r = load_from_bulk(states=states)
        print(f"[bulk] states={states}")
        print(f"  inserted={r['inserted']}  duplicate={r['duplicate']}")
        print(f"  skipped_year={r['skipped_year']}  skipped_status={r['skipped_status']}")
        print(f"  skipped_office={r['skipped_office']}  skipped_state={r['skipped_state']}")
        print(f"  errors={r['errors']}  pcc_links_available={r['pcc_links_available']}")
        print(f"  qa_flags -> review_queue={r['qa_flags']}")
        return 0

    # Fallback: API
    from pipeline.fec import load_state
    grand_ins = grand_skip = 0
    for st in states:
        print(f"[api] {st}...", flush=True)
        r = load_state(st)
        print(f"  inserted={r['inserted']} skipped={r['skipped']}")
        grand_ins += r["inserted"]; grand_skip += r["skipped"]
    print(f"\nTotal inserted: {grand_ins}  skipped/queued: {grand_skip}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
