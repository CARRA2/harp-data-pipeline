#!/usr/bin/env python3
"""Months whose gaps the surface-FC run can fill, from the census.

    worklist.py CENSUSDIR [--origin no-ar-cw] [--first YYYYMM] [--last YYYYMM]
                [--out worklist.txt]

A month qualifies if it has missing fields we can produce from one surface
fetch: daily FC sums, monthly FC sums, monthly FC instantaneous means.
Output lines: "<origin> <period> <fields>", chronological per origin.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml

ACCUM = {"228228", "235015", "260645", "174008", "260430", "260259", "235072",
         "146", "147", "235019", "235071", "47", "260264", "176", "169", "210",
         "177", "175", "211", "178", "179", "235017", "235018"}
INSTA = {"78", "79", "260648", "260509"}


def surface_fc(i: dict) -> bool:
    if i["status"] != "fill" or i["type"] != "fc" or i["levtype"] != "sfc":
        return False
    return i["param"] in ACCUM or (i["stream"] == "moda" and i["param"] in INSTA)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("census", type=Path)
    ap.add_argument("--origin", default=None)
    ap.add_argument("--first", default="000000")
    ap.add_argument("--last", default="999999")
    ap.add_argument("--out", type=Path, default=None)
    a = ap.parse_args()
    lines = []
    for f in sorted(a.census.glob("gaps_*.yml")):
        r = yaml.safe_load(f.read_text())
        if a.origin and r["origin"] != a.origin:
            continue
        if not (a.first <= r["period"] <= a.last):
            continue
        n = sum(len(i["dates"]) for i in r["missing"] if surface_fc(i))
        if n:
            lines.append((r["origin"], r["period"], n))
    lines.sort()
    text = "".join(f"{o} {p} {n}\n" for o, p, n in lines)
    (a.out.write_text(text) if a.out else sys.stdout.write(text))
    print(f"{len(lines)} months, {sum(n for *_, n in lines)} fields", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
