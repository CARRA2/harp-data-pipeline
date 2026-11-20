#!/usr/bin/env python3
"""Summarise the census: what is missing across the record, and what it needs.

    census_summary.py DIR [--csv out.csv]

Reads DIR/gaps_<origin>_<YYYYMM>.yml (written by find_gaps.py --year) and prints:
  1. per product: months affected and fields to fill, per origin
  2. what we can produce now vs product types still to build
  3. per year: months with gaps and fields to fill
Writes a long-format CSV (origin, period, stream, type, levtype, param, status,
product, fields) for plotting or further analysis.
"""
from __future__ import annotations

import argparse
import csv
import sys
from collections import defaultdict
from pathlib import Path

import yaml

ACCUM = {"228228", "235015", "260645", "174008", "260430", "260259", "235072",
         "146", "147", "235019", "235071", "47", "260264", "176", "169", "210",
         "177", "175", "211", "178", "179", "235017", "235018"}
INSTA = {"78", "79", "260648", "260509"}
MINMAX = {"49", "201", "202", "260646", "260647"}


def product(i: dict) -> tuple[str, bool]:
    """(product name, can we produce it now)."""
    s, t, p, lev = i["stream"], i["type"], i["param"], i["levtype"]
    period = "monthly" if s == "moda" else "daily"
    if t == "an":
        return f"{period} AN {lev}", s == "moda" and p != "260650"
    if p in ACCUM:
        return f"{period} FC accumulated", True
    if p in INSTA:
        return f"{period} FC instantaneous", s == "moda"
    if p in MINMAX:
        return f"{period} FC min/max", False
    if p == "260015":
        return f"{period} FC precipitation type", False
    return f"{period} {t} {lev} other", False


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("dir", type=Path)
    ap.add_argument("--csv", type=Path, default=None)
    a = ap.parse_args()
    files = sorted(a.dir.glob("gaps_*.yml"))
    if not files:
        sys.exit(f"no gaps_*.yml in {a.dir}")

    rows, months = [], defaultdict(set)
    for f in files:
        r = yaml.safe_load(f.read_text())
        o, per = r["origin"], r["period"]
        months[o].add(per)
        for i in r["missing"]:
            n = len(i["dates"]) * len(i["levels"] or [None])
            prod, ok = product(i)
            if i["status"] != "fill":
                prod, ok = f"({i['status']})", False
            rows.append({"origin": o, "period": per, "stream": i["stream"],
                         "type": i["type"], "levtype": i["levtype"], "param": i["param"],
                         "status": i["status"], "product": prod, "can_produce": ok,
                         "fields": n})

    origins = sorted(months)
    print(f"census: {len(files)} month reports, "
          + ", ".join(f"{o} {min(months[o])}..{max(months[o])} ({len(months[o])} months)"
                      for o in origins))

    # 1. per product
    agg = defaultdict(lambda: {"months": set(), "fields": 0, "ok_fields": 0})
    for r in rows:
        k = (r["product"], r["origin"])
        agg[k]["months"].add(r["period"]); agg[k]["fields"] += r["fields"]
        if r["can_produce"]:
            agg[k]["ok_fields"] += r["fields"]
    print("\n1. Missing per product")
    print(f"   {'product':34} {'origin':9} {'months':>6} {'fields':>10}  producible now")
    for (prod, o), v in sorted(agg.items(), key=lambda kv: (-kv[1]['fields'], kv[0])):
        okf = v["ok_fields"]
        can = ("yes" if okf == v["fields"] else "no" if okf == 0
               else f"partly ({okf} of {v['fields']} fields)")
        print(f"   {prod:34} {o:9} {len(v['months']):6} {v['fields']:10}  {can}")

    # 2. producible now vs to build
    fill = [r for r in rows if r["status"] == "fill"]
    now = sum(r["fields"] for r in fill if r["can_produce"])
    later = sum(r["fields"] for r in fill if not r["can_produce"])
    for o in origins:
        mo_now = {r["period"] for r in fill if r["origin"] == o and r["can_produce"]}
        mo_any = {r["period"] for r in fill if r["origin"] == o}
        print(f"\n2. {o}: {len(months[o]) - len(mo_any)} months complete, "
              f"{len(mo_any)} with gaps to fill, {len(mo_now)} with gaps we can fill now")
    print(f"   fields we can fill now: {now}; fields needing products not built yet: {later}")

    # 3. per year
    print("\n3. Per year (months with gaps to fill / fields)")
    yr = defaultdict(lambda: defaultdict(lambda: [set(), 0]))
    for r in fill:
        y = r["period"][:4]
        yr[y][r["origin"]][0].add(r["period"]); yr[y][r["origin"]][1] += r["fields"]
    print("   year  " + "  ".join(f"{o:>20}" for o in origins))
    for y in sorted({p[:4] for o in origins for p in months[o]}):
        print(f"   {y}  " + "  ".join(
            f"{len(yr[y][o][0]):4} mo {yr[y][o][1]:10} f" for o in origins))

    if a.csv:
        with a.csv.open("w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()) if rows else ["origin"])
            w.writeheader(); w.writerows(rows)
        print(f"\nCSV: {a.csv}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
