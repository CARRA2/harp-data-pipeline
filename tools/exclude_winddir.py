#!/usr/bin/env python3
"""Remove wind-direction parameters from arxiv_fields.yml (the fill config).

Decision (2026-11): wind direction is EXCLUDED from the means backfill, because
its daily/monthly means were computed with a naive linear average (wrong near
the 0/360 deg discontinuity) and the fix is not yet in place. This script strips
the two wind-direction paramIds from every param list in arxiv_fields.yml so the
fill never fetches or re-archives them:

    260260  10m wind direction      -> appears in the sfc param lists
    3031    height wind direction   -> appears in the hl param lists

It is idempotent (safe to re-run) and only touches `param:` lines. It rewrites
the file in place after a one-line report of what it removed.

Usage:
    python exclude_winddir.py mars_scr/arxiv_fields.yml
    python exclude_winddir.py mars_scr/arxiv_fields.yml --check   # report only
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

WIND_DIR = {"260260", "3031"}


def strip_params(param_value: str) -> tuple[str, list[str]]:
    """Return (cleaned '/'-joined value, list of removed paramIds)."""
    parts = [p.strip() for p in param_value.split("/") if p.strip()]
    kept = [p for p in parts if p not in WIND_DIR]
    removed = [p for p in parts if p in WIND_DIR]
    return "/".join(kept), removed


def process(text: str) -> tuple[str, int, set[str]]:
    """Rewrite every 'param:' line, stripping wind-dir ids. Preserve indent."""
    out_lines = []
    n_lines_changed = 0
    all_removed: set[str] = set()
    # match:  <indent>param: <value>   (YAML style used in arxiv_fields.yml)
    pat = re.compile(r"^(\s*param:\s*)(\S.*?)\s*$")
    for line in text.splitlines():
        m = pat.match(line)
        if not m:
            out_lines.append(line)
            continue
        prefix, value = m.group(1), m.group(2)
        cleaned, removed = strip_params(value)
        if removed:
            n_lines_changed += 1
            all_removed.update(removed)
            out_lines.append(f"{prefix}{cleaned}")
        else:
            out_lines.append(line)
    # keep a trailing newline if the original had one
    result = "\n".join(out_lines)
    if text.endswith("\n"):
        result += "\n"
    return result, n_lines_changed, all_removed


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("yaml_file", type=Path, help="path to arxiv_fields.yml")
    ap.add_argument("--check", action="store_true",
                    help="report what would be removed, write nothing")
    args = ap.parse_args()

    if not args.yaml_file.is_file():
        sys.exit(f"not found: {args.yaml_file}")

    original = args.yaml_file.read_text()
    new_text, n_changed, removed = process(original)

    if not removed:
        print(f"{args.yaml_file}: no wind-direction params present "
              f"({'/'.join(sorted(WIND_DIR))}) — nothing to do")
        return 0

    print(f"{args.yaml_file}: removed {sorted(removed)} from {n_changed} "
          f"param line(s)")

    if args.check:
        print("  --check: no file written")
        return 0

    args.yaml_file.write_text(new_text)
    print("  written")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())