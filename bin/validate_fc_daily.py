#!/usr/bin/env python3
"""Compare our daily FC sums (dame) for a period with the archive.

    validate_fc_daily.py PERIOD ORIGIN [--work DIR]

Ours: WORK/means/day_sum.fc.<param>.sfc.<period>.grib2 (written by
calc_fc_means.py --daily). Official: fetched in ONE MARS request (cached in
WORK/official_dame/ for reruns), then compared per param and day.

Verdict per param (worst day wins):
  MATCH     every day identical (grib_compare -P silent)
  ROUNDING  values differ by at most 3 packing steps, headers identical
  HEADER    a header key differs (listed)
  DIFF      values differ by more than 3 packing steps
  MISSING   our file, or official days, absent
Also reports whether the archive has negative values where we do (clipping).
Exit 0 only if every param is MATCH or ROUNDING.
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

PARAMS = ["228228", "235015", "260645", "174008", "260430", "260259", "235072",
          "146", "147", "235019", "235071", "47", "260264", "176", "169", "210",
          "177", "175", "211", "178", "179", "235017", "235018"]
PACKING_KEYS = {"values", "codedValues", "referenceValue", "binaryScaleFactor",
                "decimalScaleFactor", "totalLength", "section7Length",
                "packingError"}


def sh(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def split(src: Path, outdir: Path, tag: str) -> None:
    outdir.mkdir(parents=True, exist_ok=True)
    r = sh(["grib_copy", src.as_posix(),
            (outdir / f"{tag}.[paramId].[dataDate].grib").as_posix()])
    if r.returncode:
        sys.exit(f"grib_copy failed on {src}: {r.stderr[-300:]}")


def n_negative(f: Path) -> int:
    r = sh(["grib_get_data", "-m", "nan", f.as_posix()])
    return sum(1 for l in r.stdout.splitlines()[1:]
               if (p := l.split()) and len(p) == 3 and p[2] != "nan" and float(p[2]) < 0)


def compare(ours: Path, off: Path) -> tuple[str, str, float]:
    """(kind, detail, steps): kind in MATCH / HEADER / VALUES."""
    r = sh(["grib_compare", "-P", ours.as_posix(), off.as_posix()])
    out = r.stdout + r.stderr
    if not out.strip():
        return "MATCH", "", 0.0
    keys = set(re.findall(r"^\s*(?:long|string|double|bytes) \[([A-Za-z0-9_]+)\]",
                          out, re.M)) - PACKING_KEYS
    if keys:
        return "HEADER", ",".join(sorted(keys)), 0.0
    # "max absolute diff." (values) and "absolute diff." (e.g. referenceValue)
    diffs = [float(x) for x in re.findall(r"absolute diff\. = ([0-9.eE+-]+)", out)]
    if not diffs and "values" not in out and "Different number of messages" not in out:
        # only packing keys differ (e.g. binaryScaleFactor of an all-zero field,
        # where no values are encoded at all): the data are the same
        return "MATCH", "", 0.0
    bsf = int(sh(["grib_get", "-p", "binaryScaleFactor", ours.as_posix()]).stdout.split()[0])
    md = max(diffs) if diffs else None
    steps = md / 2.0 ** bsf if md is not None else float("inf")
    return "VALUES", f"{md:.3g}" if md is not None else "?", steps


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("period")
    ap.add_argument("origin")
    ap.add_argument("--work", type=Path, default=None)
    ap.add_argument("--params", nargs="*", default=PARAMS)
    a = ap.parse_args()
    work = a.work or Path(os.environ.get("FILLROOT", Path(os.environ["SCRATCH"]) /
                                         "mars-pull/carra1")) / a.origin / a.period
    y, m = int(a.period[:4]), int(a.period[4:6])
    nd = calendar.monthrange(y, m)[1]
    days = [f"{a.period}{d:02d}" for d in range(1, nd + 1)]

    offdir = work / "official_dame"
    offall = offdir / "dame_fc_sums.grib"
    if not offall.exists() or offall.stat().st_size == 0:
        offdir.mkdir(parents=True, exist_ok=True)
        print("fetching the official dame fc sums (one request)...", flush=True)
        req = (f"retrieve, class=rr, database=marser, date={days[0]}/to/{days[-1]}, "
               f"expver=prod, levtype=sfc, origin={a.origin}, stream=dame, type=fc, "
               f"param={'/'.join(PARAMS)}, target=\"{offall}\"\n")
        r = subprocess.run(["mars"], input=req, capture_output=True, text=True)
        (offdir / "mars.log").write_text(r.stdout + r.stderr)
        if not offall.exists() or offall.stat().st_size == 0:
            sys.exit(f"official retrieve failed, see {offdir / 'mars.log'}")

    bad = 0
    print(f"{'PARAM':8} {'VERDICT':9} DETAIL")
    with tempfile.TemporaryDirectory(dir=work) as td:
        td = Path(td)
        split(offall, td / "off", "o")
        for p in a.params:
            ours = work / "means" / f"day_sum.fc.{p}.sfc.{a.period}.grib2"
            if not ours.exists():
                print(f"{p:8} {'MISSING':9} no {ours.name}"); bad = 1; continue
            split(ours, td / "ours", "u")
            worst, detail, maxsteps, nmiss = "MATCH", "", 0.0, 0
            only_off, only_ours, ncmp = [], [], 0
            neg_ours = neg_off = 0
            for d in days:
                # the daily field's dataDate is the reference date, D-1
                ref = (dt.date(int(d[:4]), int(d[4:6]), int(d[6:]))
                       - dt.timedelta(days=1)).strftime("%Y%m%d")
                fo, fu = td / "off" / f"o.{p}.{ref}.grib", td / "ours" / f"u.{p}.{ref}.grib"
                if not fo.exists() or not fu.exists():
                    nmiss += 1
                    if fo.exists():
                        only_off.append(d[6:])
                    elif fu.exists():
                        only_ours.append(d[6:])
                    continue
                ncmp += 1
                kind, det, steps = compare(fu, fo)
                if kind == "HEADER" and worst != "HEADER":
                    worst, detail = "HEADER", f"keys: {det} (e.g. {d})"
                elif kind == "VALUES" and worst == "MATCH":
                    worst = "VALUES"
                if kind == "VALUES" and steps > maxsteps:
                    maxsteps, detail_v = steps, f"max diff {det} = {steps:.1f} packing steps ({d})"
                if p == "228228":
                    neg_ours += n_negative(fu)
                    neg_off += n_negative(fo)
            # judge the days present on both sides; report absent days apart
            # (a MISSING verdict must not hide a difference on the other days)
            if ncmp == 0:
                verdict, detail = "MISSING", "no day on both sides"
            elif worst == "HEADER":
                verdict = "HEADER"
            elif worst == "VALUES":
                verdict = "ROUNDING" if maxsteps <= 3 else "DIFF"
                detail = detail_v
            else:
                verdict = "MATCH"
            if p == "228228":
                detail += f"  [negatives on compared days: ours={neg_ours} archive={neg_off}]"
            if nmiss:
                detail += (f"  [compared {ncmp} days; only in archive: "
                           f"{','.join(only_off) or '-'}; only ours: {','.join(only_ours) or '-'}; "
                           f"neither: {nmiss - len(only_off) - len(only_ours)}]")
            if verdict not in ("MATCH", "ROUNDING"):
                bad = 1
            print(f"{p:8} {verdict:9} {detail}", flush=True)
            for f in (td / "ours").glob("*.grib"):
                f.unlink()
    return bad


if __name__ == "__main__":
    raise SystemExit(main())
