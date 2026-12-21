#!/usr/bin/env python3
"""Compare our daily (dame) or monthly (moda) AN means for a period with the archive.

    validate_an_daily.py PERIOD ORIGIN --monthly [--levtypes ...]   monthly means

    validate_an_daily.py PERIOD ORIGIN [--levtypes sfc,pl,...] [--days 1,15,31 | --all-days]
                         [--work DIR] [--templates DIR]

Ours: WORK/means/day_mean.an.<param>.<lev>.<period>.grib2 (from
stamp_daily_mean_an.py). Official: one MARS retrieve per level type, for the
params and levels of the completeness template, for a few sample days by
default (first, middle, last) to keep the tape load small; cached in
WORK/official_dame_an/ for reruns.

Verdict per param and level type (worst field wins):
  MATCH     every field identical (grib_compare -P silent)
  ROUNDING  values differ by at most 3 packing steps, headers identical
  HEADER    a header key differs (listed)
  DIFF      values differ by more than 3 packing steps
  MISSING   our file, or some fields, absent (ours or archive; counts shown)
The archive is fetched with one target file per param, so MARS decides which
field belongs to which param. Matching by eccodes paramId or GRIB2 numbers is
not safe: newer eccodes read a template-8 average under another paramId (e.g.
130 -> 235130), and 134 and 151 share the GRIB2 numbers 0/3/0. The paramId this eccodes reports for our files is printed, because
the archive step depends on it.
Wind direction (260260, 3031) and the deferred 235244/263006 are not checked.
Exit 0 only if everything checked is MATCH or ROUNDING.
"""
from __future__ import annotations

import argparse
import calendar
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, (HERE.parent / "mars_scr").as_posix())
import find_gaps  # noqa: E402

SKIP = set(find_gaps.WIND_DIR) | set(find_gaps.DEFERRED)
PACKING_KEYS = {"values", "codedValues", "referenceValue", "binaryScaleFactor",
                "decimalScaleFactor", "totalLength", "section7Length",
                "packingError"}


def sh(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


IDKEYS = "[discipline]_[parameterCategory]_[parameterNumber]_[typeOfFirstFixedSurface]"


def split(src: Path, outdir: Path, tag: str) -> None:
    """One file per field of a single-param file: <tag>.<level>.<dataDate>.grib"""
    outdir.mkdir(parents=True, exist_ok=True)
    r = sh(["grib_copy", src.as_posix(),
            (outdir / f"{tag}.[level].[dataDate].grib").as_posix()])
    if r.returncode:
        sys.exit(f"grib_copy failed on {src}: {r.stderr[-300:]}")


def ident(f: Path) -> tuple[str, str]:
    """(d_c_n_surface, paramId) of the first field of f."""
    r = sh(["grib_get", "-w", "count=1", "-p",
            "discipline,parameterCategory,parameterNumber,typeOfFirstFixedSurface,paramId",
            f.as_posix()])
    v = r.stdout.split()
    if len(v) < 5:
        sys.exit(f"cannot read {f}: {r.stderr[-200:]}")
    return "_".join(v[:4]), v[4]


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
    diffs = [float(x) for x in re.findall(r"absolute diff\. = ([0-9.eE+-]+)", out)]
    if not diffs and "values" not in out and "Different number of messages" not in out:
        # only packing keys differ (e.g. binaryScaleFactor of an all-zero field,
        # where no values are encoded at all): the data are the same
        return "MATCH", "", 0.0
    bsf = int(sh(["grib_get", "-p", "binaryScaleFactor", ours.as_posix()]).stdout.split()[0])
    md = max(diffs) if diffs else None
    if md is None:      # unrecognised grib_compare output: show it instead of "?"
        raw = " | ".join(l.strip() for l in out.splitlines() if l.strip())[:300]
        return "VALUES", f"(grib_compare said: {raw})", float("inf")
    return "VALUES", f"{md:.3g}", md / 2.0 ** bsf


def template_for(templates: Path, lev: str, stream: str = "dame") -> dict:
    f = templates / f"mars_request_{lev}_levels_an_{stream}"
    if not f.exists():
        sys.exit(f"no template {f}")
    return find_gaps.parse_template(f)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("period")
    ap.add_argument("origin")
    ap.add_argument("--levtypes", default="sfc,sol,pl,hl,ml")
    ap.add_argument("--days", default=None, help="comma list of days (default first,middle,last)")
    ap.add_argument("--all-days", action="store_true")
    ap.add_argument("--monthly", action="store_true",
                    help="check the monthly means (moda) instead of the daily ones")
    ap.add_argument("--work", type=Path, default=None)
    ap.add_argument("--templates", type=Path,
                    default=HERE.parent / "missing_data" / "mars_templates_carra1")
    a = ap.parse_args()
    work = a.work or Path(os.environ.get("FILLROOT", Path(os.environ["SCRATCH"]) /
                                         "mars-pull/carra1")) / a.origin / a.period
    y, m = int(a.period[:4]), int(a.period[4:6])
    nd = calendar.monthrange(y, m)[1]
    stream = "moda" if a.monthly else "dame"
    ourpat = "mon_mean.an.{p}.{lev}.{period}.grib2" if a.monthly else \
             "day_mean.an.{p}.{lev}.{period}.grib2"
    if a.monthly:
        dnums = [1]                      # moda fields are dated the 1st
    elif a.all_days:
        dnums = list(range(1, nd + 1))
    elif a.days:
        dnums = sorted({int(x) for x in a.days.split(",")})
    else:
        dnums = sorted({1, (nd + 1) // 2, nd})
    days = [f"{a.period}{d:02d}" for d in dnums]
    print(f"{'monthly' if a.monthly else 'daily'} AN check {a.period} {a.origin}"
          + ("" if a.monthly else f", days {','.join(str(d) for d in dnums)}"), flush=True)

    offdir = work / f"official_{stream}_an"
    offdir.mkdir(parents=True, exist_ok=True)
    bad = 0
    reads_as: dict[str, str] = {}
    print(f"{'LEV':4} {'PARAM':8} {'VERDICT':9} DETAIL", flush=True)
    for lev in a.levtypes.split(","):
        t = template_for(a.templates, lev, stream)
        params = [p for p in t["param"].split("/") if p not in SKIP]
        levels = t.get("levelist")
        tag = f"{lev}_{'-'.join(f'{d:02d}' for d in dnums)}"
        # one target file per param, so MARS (not eccodes) decides which field
        # is which param: e.g. 134 and 151 share GRIB2 numbers 0/3/0
        pdir = offdir / f"{stream}_an_{tag}"
        pdir.mkdir(parents=True, exist_ok=True)

        def have(p):
            f = pdir / f"{p}.grib"
            return f.exists() and f.stat().st_size > 0

        def fetch(ps, label):
            """One MARS call with one retrieve per param. MARS stops at the first
            failing retrieve, so params after it come back empty."""
            req = "".join(
                f"retrieve, class=rr, database=marser, date={'/'.join(days)}, "
                f"expver=prod, levtype={lev}, origin={a.origin}, stream={stream}, type=an, "
                f"time=0000, step=0, param={p}, "
                + (f"levelist={levels}, " if levels else "")
                + f"target=\"{pdir / (p + '.grib')}\"\n" for p in ps)
            r = subprocess.run(["mars"], input=req, capture_output=True, text=True)
            with (offdir / f"mars_{tag}.log").open("a") as lf:
                lf.write(f"===== {label}\n{req}\n{r.stdout}{r.stderr}\n")

        # only what is not cached yet (a rerun completes an interrupted fetch)
        todo = [p for p in params if not have(p)]
        if todo:
            print(f"fetching the official {stream} an {lev} ({len(todo)} params, one request)...",
                  flush=True)
            fetch(todo, "all")
            # a failure stops MARS for every later param: retry those one by one
            for p in [p for p in todo if not have(p)]:
                fetch([p], f"retry {p}")
        with tempfile.TemporaryDirectory(dir=work) as td:
            td = Path(td)
            for p in params:
                ours = work / "means" / ourpat.format(p=p, lev=lev, period=a.period)
                offp = pdir / f"{p}.grib"
                if not ours.exists():
                    print(f"{lev:4} {p:8} {'MISSING':9} no {ours.name}", flush=True)
                    bad = 1
                    continue
                if not offp.exists() or offp.stat().st_size == 0:
                    print(f"{lev:4} {p:8} {'MISSING':9} archive retrieve gave nothing (not "
                          f"archived, or a MARS error: see {offdir.name}/mars_{tag}.log)",
                          flush=True)
                    bad = 1
                    continue
                _, ecid = ident(ours)
                if ecid != p:
                    reads_as[p] = ecid
                for d in ("off", "ours"):
                    for f in (td / d).glob("*.grib"):
                        f.unlink()
                split(offp, td / "off", "o")
                split(ours, td / "ours", "u")
                offs = {f.name[2:] for f in (td / "off").glob("o.*.grib")
                        if f.name.split(".")[2] in days}
                urs = {f.name[2:] for f in (td / "ours").glob("u.*.grib")
                       if f.name.split(".")[2] in days}
                worst, hdr, maxsteps, vdet = "MATCH", "", 0.0, ""
                for k in sorted(offs & urs):
                    kind, det, steps = compare(td / "ours" / f"u.{k}", td / "off" / f"o.{k}")
                    if kind == "HEADER" and worst != "HEADER":
                        worst, hdr = "HEADER", f"keys: {det} (e.g. level.date {k[:-5]})"
                    elif kind == "VALUES" and worst == "MATCH":
                        worst = "VALUES"
                    if kind == "VALUES" and steps > maxsteps:
                        vdet = (f"max diff {det} = {steps:.1f} packing steps "
                                if steps != float("inf") else f"{det} ")
                        maxsteps, vdet = steps, vdet + f"(level.date {k[:-5]})"
                miss = ""
                if offs - urs or urs - offs:
                    miss = (f"  [fields only in archive: {len(offs - urs)}, "
                            f"only ours: {len(urs - offs)}, compared: {len(offs & urs)}]")
                if not offs & urs:
                    verdict, detail = "MISSING", "nothing to compare" + miss
                elif worst == "HEADER":
                    verdict, detail = "HEADER", hdr + miss
                elif worst == "VALUES":
                    verdict = "ROUNDING" if maxsteps <= 3 else "DIFF"
                    detail = vdet + miss
                else:
                    verdict, detail = "MATCH", f"{len(offs & urs)} fields" + miss
                if verdict not in ("MATCH", "ROUNDING"):
                    bad = 1
                print(f"{lev:4} {p:8} {verdict:9} {detail}", flush=True)
    if reads_as:
        print(f"\nNOTE: this eccodes ({sh(['codes_info', '-v']).stdout.strip()}) reads our "
              f"means under other paramIds: "
              + ", ".join(f"{k}->{v}" for k, v in sorted(reads_as.items(), key=lambda x: int(x[0])))
              + "\n      gen_archive.py will refuse these until it is settled how MARS indexes them.")
    return bad


if __name__ == "__main__":
    raise SystemExit(main())
