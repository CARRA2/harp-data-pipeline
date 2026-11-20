#!/usr/bin/env python3
"""Find what is missing from the archived CARRA means for one period.

For each completeness template (missing_data/mars_templates_carra1/
mars_request_*), run a MARS `list` (table output) for the period and compare
what exists with what the template says a complete month contains:
  moda: every param x level, for date=YYYYMM01
  dame: every param x level x day of the month

Uses the table listing, not `output=cost`: cost under-reports when part of the
data is already on disk. A MARS error stops the script; it is never read as
"nothing archived".

Writes a YAML report (default <workdir>/gaps.yml) listing missing fields per
(stream, type, levtype, param), and prints a summary. Wind direction and the
deferred renamed products are reported separately and never scheduled.

Usage:
    find_gaps.py --period 199501 --origin no-ar-cw \
        --templates missing_data/mars_templates_carra1 [--out gaps.yml]
"""
from __future__ import annotations

import argparse
import calendar
import re
import subprocess
import sys
from pathlib import Path

import yaml

WIND_DIR = {"260260", "3031"}        # excluded until the circular-mean fix
DEFERRED = {"235244", "263006"}      # archived under another paramId than the source
# Products in a template that are deliberately not filled for one stream.
# Precipitation type is categorical: a monthly average is not meaningful, and
# the original production left it out (only one month in the record has one).
NOT_FILLED = {("moda", "260015"): "not filled (precipitation type has no monthly mean)"}

_KV = re.compile(r"(\w+)\s*=\s*([^,\n]+)")


def parse_template(path: Path) -> dict:
    """key=value pairs of a template. Tolerates a missing comma between lines."""
    keys = {}
    for line in path.read_text().splitlines():
        for k, v in _KV.findall(line):
            keys[k.strip().lower()] = v.strip()
    return keys


def parse_listing(text: str) -> tuple[list[dict], int | None]:
    """Rows of a MARS `list` table output, each a dict of all keys (block
    keys merged with the row's columns). Also returns the 'Entries' total."""
    rows, block, cols, entries = [], {}, None, None
    for line in text.splitlines():
        s = line.strip()
        m = re.match(r"Entries\s*:\s*([\d,]+)", s)
        if m:
            entries = int(m.group(1).replace(",", ""))
            continue
        if not s:
            cols = None
            continue
        if s.startswith("mars -") or s.startswith("Grand Total") or s.startswith("==="):
            cols = None
            continue
        toks = s.split()
        if "param" in toks and "offset" in toks:          # table header
            cols = toks
            continue
        if cols:
            if len(toks) == len(cols):
                rows.append({**block, **dict(zip(cols, toks))})
            continue
        m = re.match(r"^([A-Za-z_]+(?:\[\d+\])?)\s*=\s*(.+)$", s)   # block key
        if m and not s.isupper():
            k = m.group(1).lower()
            if k == "class":            # a new block (listings can hold several)
                block = {}
            block[k] = m.group(2).strip()
    return rows, entries


def run_list(request: str) -> str:
    out = subprocess.run(["mars"], input=request, capture_output=True, text=True)
    text = out.stdout + out.stderr
    if out.returncode != 0 or re.search(r"\bERROR\b", text):
        err = [l for l in text.splitlines() if "ERROR" in l][:3]
        raise SystemExit("MARS list failed:\n" + "\n".join(err or [text[-500:]]))
    return text


def _days(period: str) -> list[str]:
    y, m = int(period[:4]), int(period[4:6])
    return [f"{period}{d:02d}" for d in range(1, calendar.monthrange(y, m)[1] + 1)]


def check_template_periods(path: Path, periods: list[str], origin: str) -> dict:
    """One MARS list for a template covering several consecutive months
    (e.g. a year). Returns {period: result} with the same result shape as
    check_template."""
    t = parse_template(path)
    stream, typ, lev = t["stream"], t["type"], t["levtype"]
    periods = sorted(periods)
    if stream == "moda":            # MARS rejects date ranges for moda
        date_req = "/".join(f"{p}01" for p in periods)
    else:
        date_req = f"{periods[0]}01/to/{_days(periods[-1])[-1]}"
    params = t["param"].split("/")
    levels = t["levelist"].split("/") if "levelist" in t else [None]

    req = (f"list, class={t.get('class', 'rr')}, database={t.get('database', 'marser')}, "
           f"date={date_req}, expver={t.get('expver', 'prod')}, levtype={lev}, "
           f"origin={origin}, param={t['param']}, stream={stream}, type={typ}")
    if "levelist" in t:
        req += f", levelist={t['levelist']}"
    rows, entries = parse_listing(run_list(req + "\n"))
    if entries is not None and entries != len(rows):
        raise SystemExit(f"{path.name}: parsed {len(rows)} rows but MARS reported "
                         f"{entries} entries; listing format not understood")

    present = set()
    for r in rows:
        if r.get("missing", ".") != ".":
            continue
        p = r.get("param")
        lv = r.get("levelist") if levels != [None] else None
        raw = re.sub(r"\D", "", r.get("date") or "")
        if stream == "moda":
            mon = raw[:6] if len(raw) >= 6 else re.sub(r"\D", "", r.get("month") or "")[:6]
            d = f"{mon}01"
        else:
            d = raw[:8]
        present.add((p, lv, d))

    out = {}
    for per in periods:
        dates = [f"{per}01"] if stream == "moda" else _days(per)
        missing = []
        for p in params:
            for lv in levels:
                miss = [d for d in dates if (p, lv, d) not in present]
                if miss:
                    missing.append({"param": p, "level": lv, "dates": miss})
        expected = len(params) * len(levels) * len(dates)
        out[per] = {"template": path.name, "stream": stream, "type": typ,
                    "levtype": lev, "expected": expected,
                    "present": expected - sum(len(x["dates"]) for x in missing),
                    "missing": missing}
    return out


def check_template(path: Path, period: str, origin: str) -> dict:
    return check_template_periods(path, [period], origin)[period]


def summarise(results: list[dict]) -> list[dict]:
    """Group missing fields per (stream,type,levtype,param), split out
    excluded params."""
    items = []
    for r in results:
        by_param: dict[str, dict] = {}
        for x in r["missing"]:
            e = by_param.setdefault(x["param"], {"levels": set(), "dates": set()})
            if x["level"] is not None:
                e["levels"].add(x["level"])
            e["dates"].update(x["dates"])
        for p, e in by_param.items():
            status = ("excluded (wind direction)" if p in WIND_DIR
                      else "deferred" if p in DEFERRED
                      else NOT_FILLED.get((r["stream"], p), "fill"))
            items.append({"stream": r["stream"], "type": r["type"],
                          "levtype": r["levtype"], "param": p, "status": status,
                          "levels": sorted(e["levels"], key=int) or None,
                          "dates": sorted(e["dates"])})
    return items


FIRST, LAST = "199009", "202512"      # CARRA1 record


def write_report(path: Path, period: str, origin: str, results: list[dict]) -> list[dict]:
    items = summarise(results)
    path.write_text(yaml.safe_dump(
        {"period": period, "origin": origin,
         "templates": [{k: r[k] for k in ("template", "stream", "type", "levtype",
                                          "expected", "present")} for r in results],
         "missing": items}, sort_keys=False))
    return items


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--period", help="YYYYMM")
    g.add_argument("--year", help="YYYY: one MARS list per template for the whole "
                                  "year; writes OUTDIR/gaps_<origin>_<YYYYMM>.yml")
    ap.add_argument("--origin", required=True)
    ap.add_argument("--templates", type=Path, required=True)
    ap.add_argument("--out", type=Path, default=Path("gaps.yml"),
                    help="report file (--period)")
    ap.add_argument("--outdir", type=Path, default=Path("."),
                    help="report directory (--year)")
    ap.add_argument("--first", default=FIRST, help="first month of the record")
    ap.add_argument("--last", default=LAST, help="last month of the record")
    args = ap.parse_args()

    tmpls = sorted(args.templates.glob("mars_request_*"))
    if not tmpls:
        sys.exit(f"no mars_request_* templates in {args.templates}")

    if args.year:
        periods = [f"{args.year}{m:02d}" for m in range(1, 13)
                   if args.first <= f"{args.year}{m:02d}" <= args.last]
        if not periods:
            sys.exit(f"{args.year} is outside {args.first}..{args.last}")
        per_tmpl = [check_template_periods(t, periods, args.origin) for t in tmpls]
        args.outdir.mkdir(parents=True, exist_ok=True)
        for per in periods:
            results = [pt[per] for pt in per_tmpl]
            items = write_report(args.outdir / f"gaps_{args.origin}_{per}.yml",
                                 per, args.origin, results)
            fill = [i for i in items if i["status"] == "fill"]
            nf = sum(len(i["dates"]) * len(i["levels"] or [None]) for i in fill)
            short = sorted({r["template"].replace("mars_request_", "")
                            for r in results if r["present"] < r["expected"]})
            print(f"{args.origin} {per}: to fill {nf:6} fields"
                  + (f"  [{', '.join(short)}]" if short else ""), flush=True)
        return 0

    results = [check_template(t, args.period, args.origin) for t in tmpls]
    items = write_report(args.out, args.period, args.origin, results)
    print(f"gaps for {args.period} {args.origin}")
    print(f"  {'stream':6} {'type':4} {'levtype':7} {'present':>9} / {'expected':<9} template")
    for r in results:
        flag = "" if r["present"] == r["expected"] else "  <-- missing"
        print(f"  {r['stream']:6} {r['type']:4} {r['levtype']:7} "
              f"{r['present']:>9} / {r['expected']:<9} {r['template']}{flag}")
    fill = [i for i in items if i["status"] == "fill"]
    other = [i for i in items if i["status"] != "fill"]
    print(f"to fill: {len(fill)} (stream,type,levtype,param) groups, "
          f"{sum(len(i['dates']) * len(i['levels'] or [None]) for i in fill)} fields")
    for i in other:
        print(f"  not filled, {i['status']}: {i['stream']} {i['type']} "
              f"{i['levtype']} {i['param']}")

    print(f"report: {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())