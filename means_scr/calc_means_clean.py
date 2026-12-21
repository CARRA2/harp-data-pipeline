#!/usr/bin/env python3
"""Daily and monthly means from the per-group fetch output (non-accumulated).

Clean rewrite of the means step, taking the new fetch shape as input:

    AN_<LEV>_<PERIOD>.grb                 analysis  (step 0, 8 times)
    FC_<LEV>_<PERIOD>.long.grb            forecast  (00/12, steps 1..30)
    FC_<LEV>_<PERIOD>.short.grb           forecast  (other times, steps 1/2/3)
    FC_<LEV>_<PERIOD>.grb                 (ml: steps 1/2, all times)

WHAT THIS STAGE PRODUCES
------------------------
Only the *non-accumulated analysis* monthly means, i.e. the archive's
``stream=moda, type=an`` products. Verified against the live archive
(moda_products.tsv): for CARRA1 the an/fc product split is

    sfc : 28 an  +  27 fc          sol/pl/ml/hl : an only
    * every fc product is an accumulated/flux/min-max field (step-differencing);
    * no an product is accumulated;
    * so the simple-mean stage is AN-ONLY at every level type.

This stage therefore NEVER emits an fc mean. The 27 fc products (precip, fluxes,
radiation, min/max, ...) are built by the separate accumulation stage, which
also handles the T+3 forecast construction. Wind direction (sfc 260260, hl 3031)
is in the an set but is EXCLUDED here until the circular-mean fix lands.

HOW IT MEANS
------------
For each (an, param, level) in the product matrix that is present in the fetched
AN file, it:
  1. extracts that param/level for one day (grib_copy template split -- one pass),
  2. runs grib_mean.x -k time,step over the day's fields  -> one daily-mean field
     (verified: 8 analysis times, step 0 -> 1 field),
  3. after all days, runs grib_mean.x -k date -n <ndays> over the daily means
     -> one monthly-mean field.

The output monthly means carry productDefinitionTemplateNumber=0 (instantaneous);
the header-correction step (ported from Carlos's rules_correct_files) stamps
template 8 (time-interval average) before archiving. That is a separate step.

RECONCILIATION (matrix drives, warn on mismatch)
------------------------------------------------
The product matrix is authoritative. For each level type we iterate the matrix's
an params and:
  * param in matrix AND in the fetched file  -> mean it,
  * param in matrix but NOT in the file       -> WARN (a gap to fill),
  * param in the file but NOT in the matrix   -> WARN (unexpected product).

Usage:
    calc_means_clean.py --workdir $WORK --period 199501 --origin no-ar-cw \
        --gmbin /path/to/grib_mean.x --products moda_products_carra1.tsv \
        [--levtypes sfc,sol,pl,ml,hl] [--daily-only]
"""
from __future__ import annotations

import argparse
import calendar
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

# Wind direction is excluded entirely (naive linear mean is wrong at the 0/360
# wrap; the circular-mean fix is deferred). Defensive even though the archive
# lists these as an products.
WIND_DIR = {"260260", "3031"}

# Renamed-from-source products: archived under a paramId that differs from the
# OPER source param, so a plain fetch of the archived id finds nothing. DEFERRED
# pending confirmation of the exact sourcing (see moda_products_carra1.NOTES.md):
#   235244 <- source 173     (time-mean surface roughness)
#   263006 <- source 260649  (sea ice surface temperature)
# Listed in the matrix (the archive set is authoritative) but skipped here with a
# note rather than a gap warning, so genuine gaps stay visible.
RENAMED_SOURCE = {"235244", "263006"}

# Accumulated params (precip / flux / radiation / min-max family). Every CARRA1
# fc product is one of these; none of the an products are. Kept as a defensive
# guard: if an accumulated param ever appears in the an-processing loop, skip it
# and warn rather than compute a wrong simple mean.
ACCUM_PARAMS = {
    "228228", "235015", "260645", "174008", "260430", "260259", "235072",
    "146", "147", "235019", "235071", "47", "260264", "176", "169", "210",
    "177", "175", "211", "178", "179", "235017", "235018", "49", "201", "202",
    "260646", "260647", "260648", "260015", "78", "79", "260509",
}


def run(cmd: list[str], **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kw)


def grib_params(path: Path) -> set[str]:
    """Distinct paramId values present in a GRIB file."""
    out = run(["grib_get", "-p", "paramId", path.as_posix()]).stdout
    return {line.strip() for line in out.splitlines() if line.strip()}


def load_products(path: Path) -> dict[tuple[str, str], list[str]]:
    """Read the product matrix TSV (levtype, type, param) -> {(lev,typ): [params]}.

    This is the authoritative set of archive products the means must match.
    """
    prods: dict[tuple[str, str], list[str]] = defaultdict(list)
    with path.open() as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) != 3 or parts[0] == "levtype":
                continue
            lev, typ, param = parts
            prods[(lev, typ)].append(param)
    return prods


def split_by_day_param(src: Path, scratch: Path, tag: str) -> None:
    """Split a source group file into per-(day,param) files in ONE pass.

    grib_copy with a filename template reads the giant source file exactly once
    and writes small files keyed by date+paramId -- instead of re-scanning the
    whole file once per (param, day). Output: <scratch>/<tag>.[date].[paramId].grb
    """
    if not src.exists():
        return
    template = (scratch / f"{tag}.[date].[paramId].grb").as_posix()
    run(["grib_copy", src.as_posix(), template])


def _an_source(workdir: Path, period: str, lev: str) -> Path | None:
    """The analysis group file for a level type, if present."""
    p = workdir / f"AN_{lev.upper()}_{period}.grb"
    return p if p.exists() else None


def daily_mean(workdir: Path, period: str, lev: str, want_params: list[str],
               gmbin: str, out_dir: Path) -> list[Path]:
    """Daily means for the matrix's an params of one level type.

    Matrix drives, warn on mismatch. Returns the per-param stacked-daily-mean
    files (input to the monthly mean)."""
    y, m = int(period[:4]), int(period[4:6])
    ndays = calendar.monthrange(y, m)[1]

    src = _an_source(workdir, period, lev)
    if src is None:
        print(f"  {lev}/an: no AN source file -- skipping "
              f"(expected {workdir}/AN_{lev.upper()}_{period}.grb)")
        return []

    present = grib_params(src)
    # drop wind-dir (excluded) and renamed-from-source (deferred) from the set we
    # expect to find and mean here.
    want = [p for p in want_params if p not in WIND_DIR and p not in RENAMED_SOURCE]

    deferred = sorted((set(want_params) & RENAMED_SOURCE))
    if deferred:
        print(f"  note {lev}/an: deferred renamed-from-source products "
              f"(not fetched/produced yet): {' '.join(deferred)}")

    # --- reconcile: matrix vs what is actually in the file ---------------
    want_set = set(want)
    missing = [p for p in want if p not in present]                 # gap to fill
    extra = sorted(present - want_set - WIND_DIR)                    # unexpected
    accum_in_an = sorted(want_set & ACCUM_PARAMS)                    # should be empty
    if missing:
        print(f"  WARN {lev}/an: matrix params absent from fetched file "
              f"(gaps): {' '.join(missing)}")
    if extra:
        print(f"  WARN {lev}/an: fetched file has an params NOT in the matrix "
              f"(unexpected): {' '.join(extra)}")
    if accum_in_an:
        print(f"  WARN {lev}/an: accumulated params in the an set, skipping "
              f"(handled by the accum stage): {' '.join(accum_in_an)}")

    params = [p for p in want if p in present and p not in ACCUM_PARAMS]
    if not params:
        print(f"  {lev}/an: no matrix params present to mean")
        return []
    print(f"  {lev}/an: {len(params)} params x {ndays} days "
          f"(splitting 1 source file once)")

    out_dir.mkdir(parents=True, exist_ok=True)
    split_dir = out_dir / f"_split_an_{lev}_{period}"
    split_dir.mkdir(parents=True, exist_ok=True)
    tag = f"an_{lev}"
    split_by_day_param(src, split_dir, tag)     # ONE pass over the giant file

    written: list[Path] = []
    for param in params:
        stacked = out_dir / f"daymeans.an.{param}.{lev}.{period}.grib2"
        stacked.unlink(missing_ok=True)
        ndays_got = 0
        for d in range(1, ndays + 1):
            day = f"{y:04d}{m:02d}{d:02d}"
            pieces = sorted(split_dir.glob(f"{tag}.{day}.{param}.grb*"))
            if not pieces:
                continue
            day_in = split_dir / f"_cat.{param}.{day}.grb"
            with day_in.open("wb") as out:
                for p in pieces:
                    out.write(p.read_bytes())
            day_mean = split_dir / f"_dm.{param}.{day}.grb"
            try:
                # -n: a daily mean only from all 8 analyses (per level)
                run([gmbin, "-i", day_in.as_posix(), "-o", day_mean.as_posix(),
                     "-k", "time,step", "-n", str(STEPS_PER_DAY)])
            except subprocess.CalledProcessError as e:
                print(f"    an {param} {day}: no daily mean (not all {STEPS_PER_DAY} "
                      f"analyses present): {' '.join(((e.stdout or '') + (e.stderr or '')).split())[-150:]}")
                day_mean.unlink(missing_ok=True)
                day_in.unlink(missing_ok=True)
                continue
            day_in.unlink(missing_ok=True)
            with stacked.open("ab") as out:
                out.write(day_mean.read_bytes())
            day_mean.unlink(missing_ok=True)
            ndays_got += 1
        if ndays_got:
            written.append(stacked)
            flag = "" if ndays_got == ndays else f"  (PARTIAL {ndays_got}/{ndays})"
            print(f"    an {param}: {ndays_got} daily means{flag}")

    for p in split_dir.glob(f"{tag}.*.grb*"):
        p.unlink(missing_ok=True)
    try:
        split_dir.rmdir()
    except OSError:
        pass
    return written


STEPS_PER_DAY = 8      # 3-hourly analyses, 00 to 21 UTC
MIN_DAYS = 27          # agreed minimum number of days for a monthly mean


def monthly_mean(daily_files: list[Path], gmbin: str, out_dir: Path,
                 period: str, min_days: int = MIN_DAYS) -> tuple[list[Path], list[Path]]:
    """One monthly mean per (param, levtype) from the stacked daily means.
    Uses -k date -n <days> so grib_mean asserts the day count per level.
    A stack holds days x levels fields; grib_mean groups by everything but the
    date (so per level) and -n is checked per group: it must be the number of
    days, not the stack size (that aborted every multi-level param before)."""
    y, m = int(period[:4]), int(period[4:6])
    ndays = calendar.monthrange(y, m)[1]
    out: list[Path] = []
    skipped: list[Path] = []
    for df in daily_files:
        # name: daymeans.an.<param>.<lev>.<period>.grib2
        _, typ, param, lev, _ = df.name.split(".", 4)[:5]
        n_fields = int(run(["grib_count", df.as_posix()]).stdout.strip() or 0)
        levels = run(["grib_get", "-p", "level", df.as_posix()]).stdout.split()
        nlev = len(set(levels)) or 1
        mon = out_dir / f"mon_mean.{typ}.{param}.{lev}.{period}.grib2"
        if n_fields % nlev:
            print(f"    monthly {typ} {param} {lev}: failed: {n_fields} fields is not "
                  f"days x {nlev} levels (a level lacks some days)")
            mon.unlink(missing_ok=True)
            continue
        n_in = n_fields // nlev
        if n_in < min_days:
            print(f"    monthly {typ} {param} {lev}: skipped, only {n_in} of {ndays} days "
                  f"(minimum {min_days})", flush=True)
            mon.unlink(missing_ok=True)
            skipped.append(df)
            continue
        try:
            run([gmbin, "-i", df.as_posix(), "-o", mon.as_posix(),
                 "-k", "date", "-n", str(n_in)])
        except subprocess.CalledProcessError as e:
            print(f"    monthly {typ} {param} {lev}: failed: "
                  f"{((e.stdout or '') + (e.stderr or ''))[:200]}")
            mon.unlink(missing_ok=True)       # no half-written output
            continue
        out.append(mon)
        tag = "" if n_in == ndays else f"  (from {n_in}/{ndays} days)"
        print(f"    {typ} {param} {lev}: monthly mean, {nlev} level(s){tag}", flush=True)
    return out, skipped


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--workdir", type=Path, required=True,
                    help="period work dir holding the fetched group GRIBs")
    ap.add_argument("--period", required=True, help="YYYYMM")
    ap.add_argument("--origin", required=True)
    ap.add_argument("--gmbin", required=True, help="path to grib_mean.x")
    ap.add_argument("--products", type=Path, required=True,
                    help="product matrix TSV (levtype<TAB>type<TAB>param); "
                         "the archive's authoritative moda product set")
    ap.add_argument("--levtypes", default="sfc,sol,pl,ml,hl",
                    help="comma list of level types to process")
    ap.add_argument("--daily-only", action="store_true",
                    help="stop after daily means (skip monthly)")
    ap.add_argument("--min-days", type=int, default=MIN_DAYS,
                    help=f"fewest days a monthly mean may be built from (default {MIN_DAYS})")
    ap.add_argument("--monthly-only", action="store_true",
                    help="skip the daily means and build the monthly means from "
                         "the daymeans stacks already in WORKDIR/means")
    args = ap.parse_args()

    if len(args.period) != 6 or not args.period.isdigit():
        sys.exit("--period must be YYYYMM")
    if not Path(args.gmbin).exists():
        sys.exit(f"grib_mean.x not found: {args.gmbin}")
    if not args.products.exists():
        sys.exit(f"product matrix not found: {args.products}")

    products = load_products(args.products)
    out_dir = args.workdir / "means"
    levtypes = [s.strip() for s in args.levtypes.split(",") if s.strip()]

    all_daily: list[Path] = []
    if args.monthly_only:
        for lev in levtypes:
            for param in products.get((lev, "an"), []):
                f = out_dir / f"daymeans.an.{param}.{lev}.{args.period}.grib2"
                if f.exists() and f.stat().st_size:
                    all_daily.append(f)
                else:
                    print(f"  {lev} {param}: no daily stack {f.name}")
        print(f"monthly-only: {len(all_daily)} existing daily stacks")
    else:
        print(f"daily means (an only): {args.period} {args.origin}")
    for lev in ([] if args.monthly_only else levtypes):
        want = products.get((lev, "an"), [])
        if not want:
            print(f"  {lev}/an: no an products in the matrix -- skipping")
            continue
        all_daily += daily_mean(
            args.workdir, args.period, lev, want, args.gmbin, out_dir)
        # fc products at this level (if any) belong to the accumulation stage
        if products.get((lev, "fc")):
            print(f"  note: {lev} has {len(products[(lev,'fc')])} fc (accumulated) "
                  f"products -- handled by the accumulation stage, not here")

    if args.daily_only:
        print(f"daily-only: wrote {len(all_daily)} per-param daily-mean stacks")
        return 0

    print("monthly means:")
    mons, skipped = monthly_mean(all_daily, args.gmbin, out_dir, args.period,
                                 args.min_days)
    print(f"done: {len(all_daily)} daily stacks, {len(mons)} monthly means, "
          f"{len(skipped)} skipped (fewer than {args.min_days} days) in {out_dir}")
    failed = len(all_daily) - len(mons) - len(skipped)
    if failed:
        print(f"FAILED: {failed} monthly mean(s) not written")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
