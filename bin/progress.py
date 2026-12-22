#!/usr/bin/env python3
"""Bookkeeping: how far the means backfill has come, month by month.

    progress.py [--fillroot DIR] [--census DIR] [--csv FILE] [--years]

Joins two sources:
  census    $FILLROOT/census/gaps_<origin>_<YYYYMM>.yml - what MARS lacked when
            the census ran (the baseline). Per month: fields we can produce
            ("to fill") and fields of products not built yet.
  state     $FILLROOT/<origin>/<period>/month.status (production runner) or
            fc_month.status (surface-FC runner), else ledger.csv.

Month states, in order of progress:
  complete      nothing producible was missing at the census
  not_started   no run yet
  running       submitted, fetching or computing
  failed        needs --retry-failed
  ready         archive script written, waiting for nhx
  archived      verified in MARS (runner_status.sh --verify) or nothing left to archive

Writes a CSV (default $FILLROOT/progress.csv) and prints totals by state (and
by year with --years). The census is a snapshot: rerun census.sbatch now and
then to measure progress against MARS itself rather than our own state files.
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from collections import defaultdict
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from worklist import producible  # noqa: E402  (same product rules as the runner)

ORDER = ["complete", "not_started", "planned", "running", "failed", "ready", "archived"]
DONE = {"complete", "archived"}


def month_state(w: Path, ledger: dict, key: tuple) -> tuple[str, str]:
    """(state, detail) from the month's status file, else the ledger."""
    for name in ("month.status", "fc_month.status"):
        f = w / name
        if f.exists():
            text = f.read_text().strip()
            first = text.split()[0] if text else ""
            state = {"submitted": "running", "fetched": "running",
                     "ready_for_nhx": "ready", "verified": "archived",
                     "nothing_to_archive": "archived", "failed": "failed"}.get(first, "running")
            return state, text
    row = ledger.get(key)
    if row:
        state = {"planned": "planned", "running": "running", "failed": "failed",
                 "verified": "archived", "done": "ready"}.get(row["status"], "running")
        return state, f"ledger: {row['status']} {row['stage']} {row['updated']}"
    return "not_started", ""


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    root_default = Path(os.environ.get("FILLROOT")
                        or Path(os.environ.get("SCRATCH", ".")) / "mars-pull/carra1")
    ap.add_argument("--fillroot", type=Path, default=root_default)
    ap.add_argument("--census", type=Path, default=None)
    ap.add_argument("--csv", type=Path, default=None)
    ap.add_argument("--years", action="store_true", help="also print a table per year")
    ap.add_argument("--ledger", type=Path, default=None,
                    help="the team's ledger (default $LEDGER, else FILLROOT/ledger.csv)")
    a = ap.parse_args()
    census = a.census or a.fillroot / "census"
    out = a.csv or a.fillroot / "progress.csv"

    ledger = {}
    lf = a.ledger or Path(os.environ.get("LEDGER") or a.fillroot / "ledger.csv")
    if lf.exists():
        with lf.open() as fh:
            for r in csv.DictReader(fh):
                ledger[(r["origin"], r["period"])] = r

    files = sorted(census.glob("gaps_*.yml"))
    if not files:
        sys.exit(f"no census in {census} (run bin/census.sbatch)")
    rows = []
    for f in files:
        r = yaml.safe_load(f.read_text())
        o, p = r["origin"], r["period"]
        fill = [i for i in r["missing"] if i["status"] == "fill"]
        to_fill = sum(len(i["dates"]) * max(1, len(i["levels"] or [])) for i in fill if producible(i))
        not_built = sum(len(i["dates"]) * max(1, len(i["levels"] or [])) for i in fill if not producible(i))
        if to_fill == 0:
            state, detail = "complete", ""
        else:
            state, detail = month_state(a.fillroot / o / p, ledger, (o, p))
        owner = ledger.get((o, p), {}).get("owner", "")
        rows.append({"origin": o, "period": p, "state": state, "owner": owner,
                     "to_fill": to_fill, "not_built": not_built, "detail": detail})

    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

    # totals by state
    months = defaultdict(int)
    fields = defaultdict(int)
    for r in rows:
        months[r["state"]] += 1
        fields[r["state"]] += r["to_fill"]
    total = sum(r["to_fill"] for r in rows)
    done = sum(fields[s] for s in DONE)
    print(f"census {census} ({len(rows)} month reports), state files under {a.fillroot}\n")
    print(f"{'state':12} {'months':>7} {'fields to fill':>15}")
    for s in ORDER:
        if months[s]:
            print(f"{s:12} {months[s]:7d} {fields[s]:15,d}")
    print(f"{'total':12} {len(rows):7d} {total:15,d}")
    print(f"\nfilled: {done:,} of {total:,} producible fields "
          f"({100 * done / total if total else 100:.1f}%); "
          f"{sum(r['not_built'] for r in rows):,} more need products not built yet")

    owners = defaultdict(lambda: defaultdict(int))
    for r in rows:
        if r["owner"] and r["state"] != "complete":
            owners[r["owner"]][r["state"]] += 1
    if owners:
        print(f"\nby person (months, from {lf}):")
        for ow, st in sorted(owners.items()):
            print(f"  {ow:10} " + ", ".join(f"{s} {st[s]}" for s in ORDER if st[s]))

    if a.years:
        by = defaultdict(lambda: [0, 0, 0, 0])      # months, done months, fields, done fields
        for r in rows:
            b = by[(r["period"][:4], r["origin"])]
            b[0] += 1
            b[2] += r["to_fill"]
            if r["state"] in DONE:
                b[1] += 1
                b[3] += r["to_fill"]
        print(f"\n{'year':5} {'origin':9} {'months done':>12} {'fields done':>22}")
        for (y, o), (m, md, f_, fd) in sorted(by.items()):
            print(f"{y:5} {o:9} {md:5d}/{m:<6d} {fd:10,d}/{f_:<11,d}")
    print(f"\nCSV: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
