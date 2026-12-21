#!/usr/bin/env python3
"""Months with gaps that the production run can fill, from the census.

    worklist.py CENSUSDIR [--origin no-ar-cw] [--first YYYYMM] [--last YYYYMM]
                [--interleave] [--out worklist.txt]

A month qualifies if it lacks any field we produce: daily and monthly AN means
(all level types), daily and monthly FC sums, monthly FC instantaneous means.
Products not built yet (min/max, daily FC instantaneous, precipitation type,
260650) and excluded/deferred params do not count.
Output lines: "<origin> <period> <fields>", chronological per origin (all of
no-ar-ce, then no-ar-cw); --interleave orders by month, both origins together.
<fields> is an upper bound (the census merges levels and dates per param).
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
NOT_BUILT_AN = {"260650"}


def producible(i: dict) -> bool:
    """Same products as gen_archive.product()."""
    if i["status"] != "fill":
        return False
    if i["type"] == "an":
        return i["param"] not in NOT_BUILT_AN
    if i["type"] == "fc" and i["levtype"] == "sfc":
        return i["param"] in ACCUM or (i["stream"] == "moda" and i["param"] in INSTA)
    return False


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("census", type=Path)
    ap.add_argument("--origin", default=None)
    ap.add_argument("--first", default="000000")
    ap.add_argument("--last", default="999999")
    ap.add_argument("--interleave", action="store_true")
    ap.add_argument("--out", type=Path, default=None)
    a = ap.parse_args()
    lines = []
    for f in sorted(a.census.glob("gaps_*.yml")):
        r = yaml.safe_load(f.read_text())
        if a.origin and r["origin"] != a.origin:
            continue
        if not (a.first <= r["period"] <= a.last):
            continue
        n = sum(len(i["dates"]) * max(1, len(i["levels"] or []))
                for i in r["missing"] if producible(i))
        if n:
            lines.append((r["origin"], r["period"], n))
    lines.sort(key=(lambda x: (x[1], x[0])) if a.interleave else (lambda x: (x[0], x[1])))
    text = "".join(f"{o} {p} {n}\n" for o, p, n in lines)
    if a.out:
        a.out.write_text(text)
    else:
        sys.stdout.write(text)
    print(f"{len(lines)} months, up to {sum(n for *_, n in lines)} fields", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
