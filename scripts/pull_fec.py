#!/usr/bin/env python3
"""Pull FEC 2026 House+Senate candidates for one or more states.

Usage:
    python scripts/pull_fec.py OR
    python scripts/pull_fec.py OR CA WA
    python scripts/pull_fec.py --all
"""
import argparse
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.db import init
from pipeline.fec import load_state

STATES_50 = (
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS "
    "MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY"
).split()
# Territories with delegates (House-side only):
STATES_TERR = "DC AS GU MP PR VI".split()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("states", nargs="*", help="Two-letter USPS codes")
    ap.add_argument("--all", action="store_true", help="Load all 50 states")
    ap.add_argument("--with-territories", action="store_true")
    args = ap.parse_args()

    if args.all:
        states = list(STATES_50) + (STATES_TERR if args.with_territories else [])
    else:
        states = [s.upper() for s in args.states] or ["OR"]

    init()
    grand_ins = grand_skip = 0
    for st in states:
        print(f"[fec] {st}...", flush=True)
        r = load_state(st)
        print(f"  inserted={r['inserted']} skipped={r['skipped']}")
        grand_ins += r["inserted"]; grand_skip += r["skipped"]

    print(f"\nTotal inserted: {grand_ins}  skipped/queued: {grand_skip}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
