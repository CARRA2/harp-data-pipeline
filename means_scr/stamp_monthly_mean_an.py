#!/usr/bin/env python3
"""Stamp the monthly-mean product definition onto computed AN means.

calc_means_clean.py produces monthly means that carry
productDefinitionTemplateNumber=0 (instantaneous) -- grib_mean.x only averages
the values and leaves the product-definition section as the analysis input had
it. The archive stores monthly means as template 8 (statistical process over a
time interval). The *values* already match the archive (validated); this step
fixes the *metadata* so the field is a faithful monthly-mean product.

Port of Carlos's rules_correct_files/monthly_mean_an/grb_head_chng_monthly_mean_an
(grib_filter) to a self-contained grib_set step. Same keys, same values:

    assert  dataDate == <period>01 , dataTime == 0 ,
            productDefinitionTemplateNumber == 0 , significanceOfReferenceTime == 1
    set     productDefinitionTemplateNumber = 8
            {year,month,day,hour,minute,second}OfEndOfOverallTimeInterval
                = last day of month, 21:00:00
            numberOfMissingInStatisticalProcess = 0
            numberOfTimeRange = 1
            typeOfStatisticalProcessing = 0        (average)
            typeOfTimeIncrement = 1
            indicatorOfUnitForTimeRange = 1        (hours)
            lengthOfTimeRange = NDAYS*24 - 3       (00 UTC day 1 -> 21 UTC last day)
            indicatorOfUnitForTimeIncrement = 1
            timeIncrement = 3                      (3-hourly)

Verified against the official moda an mean for 201807 no-ar-cw
(lengthOfTimeRange=741, end 2018-07-31 21:00).

This is the AN monthly-mean stamp only. FC monthly means and the daily means use
different rules (fc asserts forecastTime==3 and shifts the reference time); those
are separate ports for the accumulation stage.

Usage:
    stamp_monthly_mean_an.py --period 201807 --means-dir $WORK/means \
        [--suffix _stamped] [--in-place] [--grib-set grib_set]

By default writes <name>_stamped.grib2 next to each input. --in-place overwrites
(a .bak is kept). Operates on mon_mean.an.*.<period>.grib2 only (never fc).
"""
from __future__ import annotations

import argparse
import calendar
import subprocess
import sys
from pathlib import Path


def run(cmd: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=True, capture_output=True, text=True)


def an_stat_keys(period: str) -> dict[str, int]:
    """The template-8 statistical-process keys for an AN monthly mean of <period>.
    (00 UTC day 1 to 21 UTC last day, 3-hourly -> range = NDAYS*24-3 hours.)"""
    y, m = int(period[:4]), int(period[4:6])
    ndays = calendar.monthrange(y, m)[1]
    return {
        "productDefinitionTemplateNumber": 8,
        "yearOfEndOfOverallTimeInterval": y,
        "monthOfEndOfOverallTimeInterval": m,
        "dayOfEndOfOverallTimeInterval": ndays,
        "hourOfEndOfOverallTimeInterval": 21,
        "minuteOfEndOfOverallTimeInterval": 0,
        "secondOfEndOfOverallTimeInterval": 0,
        "numberOfMissingInStatisticalProcess": 0,
        "numberOfTimeRange": 1,
        "typeOfStatisticalProcessing": 0,          # average
        "typeOfTimeIncrement": 1,
        "indicatorOfUnitForTimeRange": 1,          # hours
        "lengthOfTimeRange": ndays * 24 - 3,
        "indicatorOfUnitForTimeIncrement": 1,
        "timeIncrement": 3,
    }


def assert_input(f: Path, period: str, grib_get: str) -> list[str]:
    """Return a list of assertion failures (empty = OK). Mirrors Carlos's
    grib_filter asserts: the input must be a template-0 analysis at 00 UTC on
    the first of the month, start-of-forecast reference time."""
    out = run([grib_get, "-p",
               "dataDate,dataTime,productDefinitionTemplateNumber,"
               "significanceOfReferenceTime", f.as_posix()]).stdout.strip()
    problems = []
    # one message -> one line of 4 space-separated values
    rows = [r for r in out.splitlines() if r.strip()]
    for r in rows:
        dd, dt, pdtn, sig = r.split()
        if dd != f"{period}01":
            problems.append(f"dataDate={dd} != {period}01")
        if int(dt) != 0:
            problems.append(f"dataTime={dt} != 0")
        if int(pdtn) != 0:
            problems.append(f"productDefinitionTemplateNumber={pdtn} != 0")
        if int(sig) != 1:
            problems.append(f"significanceOfReferenceTime={sig} != 1")
    return problems


def already_stamped(f: Path, grib_get: str) -> bool:
    """True if every message is already a template-8 monthly mean. Lets a re-run
    be idempotent: an already-stamped file is 'done', not a failure."""
    out = run([grib_get, "-p", "productDefinitionTemplateNumber",
               f.as_posix()]).stdout.strip()
    vals = [v for v in out.split() if v]
    return bool(vals) and all(v == "8" for v in vals)


def load_product_params(products: Path) -> set[str]:
    """AN params in the product matrix (any level). Used to skip non-products
    (statics like 172/173/228002) that may sit stale in the means dir."""
    out: set[str] = set()
    with products.open() as fh:
        for line in fh:
            p = line.rstrip("\n").split("\t")
            if len(p) == 3 and p[1] == "an":
                out.add(p[2])
    return out


def stamp(f: Path, period: str, out: Path, grib_set: str) -> None:
    keys = an_stat_keys(period)
    spec = ",".join(f"{k}={v}" for k, v in keys.items())
    run([grib_set, "-s", spec, f.as_posix(), out.as_posix()])


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--period", required=True, help="YYYYMM")
    ap.add_argument("--means-dir", type=Path, required=True,
                    help="dir holding mon_mean.an.*.<period>.grib2")
    ap.add_argument("--suffix", default="_stamped",
                    help="output suffix before .grib2 (default _stamped)")
    ap.add_argument("--in-place", action="store_true",
                    help="overwrite inputs (keeps a .bak)")
    ap.add_argument("--grib-set", default="grib_set")
    ap.add_argument("--levtypes", default=None,
                    help="comma list: only these level types (lets one job per "
                         "level type run in parallel without touching the others)")
    ap.add_argument("--grib-get", default="grib_get")
    ap.add_argument("--products", type=Path, default=None,
                    help="product matrix TSV; if given, stamp only matrix an "
                         "products and skip stale non-products (statics)")
    args = ap.parse_args()

    if len(args.period) != 6 or not args.period.isdigit():
        sys.exit("--period must be YYYYMM")

    product_params = (load_product_params(args.products)
                      if args.products is not None else None)

    files = sorted(args.means_dir.glob(f"mon_mean.an.*.{args.period}.grib2"))
    # never touch fc here, nor the .bak temporaries
    files = [f for f in files if ".fc." not in f.name and not f.name.endswith(".bak")]
    if args.levtypes:
        keep = {s.strip() for s in args.levtypes.split(",")}
        files = [f for f in files if f.name.split(".")[3] in keep]
    if product_params is not None:
        kept = []
        for f in files:
            param = f.name.split(".")[2]
            if param in product_params:
                kept.append(f)
            else:
                print(f"  skip non-product {f.name} (not in matrix)")
        files = kept
    if not files:
        if args.levtypes:   # e.g. every monthly mean skipped (fewer than 27 days)
            print(f"no mon_mean.an.*.{args.period}.grib2 for {args.levtypes}: nothing to stamp")
            return 0
        sys.exit(f"no mon_mean.an.*.{args.period}.grib2 in {args.means_dir}")

    print(f"stamping {len(files)} AN monthly means for {args.period} "
          f"(template 8, lengthOfTimeRange={an_stat_keys(args.period)['lengthOfTimeRange']})")
    done = 0
    failed = 0
    for f in files:
        # idempotent: an already-stamped file counts as done (safe re-runs)
        if already_stamped(f, args.grib_get):
            done += 1
            print(f"  {f.name}: already template 8 (ok)")
            continue
        bad = assert_input(f, args.period, args.grib_get)
        if bad:
            failed += 1
            print(f"  FAIL {f.name}: input assertion failed: {'; '.join(bad)}")
            continue
        if args.in_place:
            bak = f.with_suffix(f.suffix + ".bak")
            f.replace(bak)
            try:
                stamp(bak, args.period, f, args.grib_set)
            except subprocess.CalledProcessError as e:
                bak.replace(f)   # restore on failure
                failed += 1
                print(f"  FAIL {f.name}: {(e.stderr or '')[:200]}")
                continue
            bak.unlink(missing_ok=True)
            tgt = f
        else:
            tgt = f.with_name(f.name.replace(".grib2", f"{args.suffix}.grib2"))
            try:
                stamp(f, args.period, tgt, args.grib_set)
            except subprocess.CalledProcessError as e:
                failed += 1
                print(f"  FAIL {f.name}: {(e.stderr or '')[:200]}")
                continue
        done += 1
        print(f"  {f.name} -> {tgt.name}")
    print(f"done: stamped {done}/{len(files)}  (failed {failed})")
    # succeed when nothing genuinely failed; already-stamped and skipped
    # non-products are not failures.
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
