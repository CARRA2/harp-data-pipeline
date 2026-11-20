#!/usr/bin/env python3
"""Monthly means of ACCUMULATED fc products (precip, fluxes, radiation).

The CARRA accumulated monthly-mean products (stream=moda, type=fc) are an
*average of daily accumulations*. This builds them in three steps, following the
ECMWF/Carlos recipe (validated against the archived moda fc 228228):

  1. DAILY SUM (per day, per param), via MARS `compute` server-side. CARRA
     accumulations reset at each forecast launch, so a full 00->00 daily total is
     stitched from three forecast windows, each isolated by step-differencing:

        daily_sum = (yd_12_18 - yd_12_12)   # accum 00-06 (yesterday 12Z fc)
                  + (td_00_18 - td_00_06)   # accum 06-18 (today 00Z fc)
                  + (td_12_12 - td_12_06)   # accum 18-24 (today 12Z fc)

     The raw daily sum carries productDefinitionTemplateNumber=8,
     numberOfTimeRange=1, endStep=18.

  2. MONTHLY MEAN: grib_mean.x -k date -n NDAYS over the daily sums -> the
     monthly average of daily totals (still numberOfTimeRange=1, endStep=18).

  3. HEADER STAMP: grib_filter sets the 3-range nested template 8 the archive
     uses (Average of Accumulation of Accumulation). Ported from Carlos's
     rules_correct_files/monthly_daysum_fc. See stamp_monthly_daysum_fc().

This script does its OWN per-day MARS retrieve+compute (not the AN group-file
fetch), because the compute needs specific (date,time,step) fieldsets combined
server-side.

Usage:
    calc_accum_means.py --period 201807 --origin no-ar-cw \
        --params 228228 [--workdir DIR] [--gmbin grib_mean.x] [--keep-daily]
        [--daily-only] [--no-stamp]
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
import subprocess
import sys
from pathlib import Path

# The 23 accumulated fc sfc products (Carlos CARRA_PAR_FC_ACC, all in the moda
# archive). Precip, fluxes, radiation.
ACCUM_PARAMS = [
    "228228", "235015", "260645", "174008", "260430", "260259", "235072",
    "146", "147", "235019", "235071", "47", "260264", "176", "169", "210",
    "177", "175", "211", "178", "179", "235017", "235018",
]


def run(cmd, **kw):
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kw)


def mars(request: str) -> subprocess.CompletedProcess:
    """Run a MARS request passed on stdin."""
    return subprocess.run(["mars"], input=request, check=True,
                          capture_output=True, text=True)


def ymd(d: dt.date) -> str:
    return d.strftime("%Y%m%d")


def _daily_target(origin: str, param: str, day: dt.date, workdir: Path) -> Path:
    return workdir / f"daily_sum_{origin}_fc_sfc_{ymd(day)}_param{param}.grib2"


def _complete(f: Path) -> bool:
    """A daily sum counts as done only if it holds exactly one GRIB message
    (guards against a file truncated by a killed job)."""
    if not f.exists() or f.stat().st_size == 0:
        return False
    try:
        return run(["grib_count", f.as_posix()]).stdout.strip() == "1"
    except subprocess.CalledProcessError:
        return False


def _day_block(com: str, day: dt.date, out: Path) -> str:
    td, yd = ymd(day), ymd(day - dt.timedelta(days=1))
    s = day.strftime("%d")          # day-unique fieldset names
    return f"""
retrieve, {com}, date={yd}, time=12, step=18, fieldset=a{s}
retrieve, {com}, date={yd}, time=12, step=12, fieldset=b{s}
retrieve, {com}, date={td}, time=00, step=18, fieldset=c{s}
retrieve, {com}, date={td}, time=00, step=06, fieldset=d{s}
retrieve, {com}, date={td}, time=12, step=12, fieldset=e{s}
retrieve, {com}, date={td}, time=12, step=06, fieldset=f{s}
compute, formula="(a{s} - b{s}) + (c{s} - d{s}) + (e{s} - f{s})",
    target="{out.as_posix()}"
"""


def stage_month(origin: str, params: list[str], y: int, m: int) -> None:
    """Bring the whole month's needed forecast fields off tape in ONE request,
    so the per-day retrieves read from disk cache. Without this every request
    waits on tape separately (observed: hours per day)."""
    ndays = calendar.monthrange(y, m)[1]
    d0 = dt.date(y, m, 1) - dt.timedelta(days=1)       # day before (12Z run)
    d1 = dt.date(y, m, ndays)
    req = (f"stage, origin={origin},expver=prod,class=rr,stream=oper,type=fc,"
           f"levtype=sfc,param={'/'.join(params)},"
           f"date={ymd(d0)}/to/{ymd(d1)},time=00/12,step=6/12/18\n")
    print(f"  staging {ymd(d0)}..{ymd(d1)} for {len(params)} param(s)", flush=True)
    mars(req)


def daily_sums(origin: str, param: str, y: int, m: int,
               workdir: Path) -> list[Path]:
    """All daily sums for one param and month. Days already done are skipped
    (resume). Missing days go to MARS in ONE session; any day that session
    did not produce is retried on its own, so one bad day cannot sink the rest."""
    ndays = calendar.monthrange(y, m)[1]
    days = [dt.date(y, m, d) for d in range(1, ndays + 1)]
    com = (f"origin={origin},expver=prod,class=rr,stream=oper,type=fc,"
           f"levtype=sfc,param={param}")
    todo = [d for d in days if not _complete(_daily_target(origin, param, d, workdir))]
    if todo:
        req = "".join(_day_block(com, d, _daily_target(origin, param, d, workdir))
                      for d in todo)
        try:
            mars(req)
        except subprocess.CalledProcessError as e:
            print(f"    {param}: batched MARS session failed, retrying day by day: "
                  f"{(e.stderr or e.stdout or '')[-200:]}", flush=True)
        for d in todo:
            out = _daily_target(origin, param, d, workdir)
            if _complete(out):
                continue
            try:
                mars(_day_block(com, d, out))
            except subprocess.CalledProcessError as e:
                print(f"    {param} {ymd(d)}: failed: {(e.stderr or e.stdout or '')[-200:]}",
                      flush=True)
    return [f for f in (_daily_target(origin, param, d, workdir) for d in days)
            if _complete(f)]


# Params whose archived monthly mean has negatives set to 0. Determined by
# validating all 23 against the archive (201807 no-ar-cw): only total
# precipitation shows the clipped pattern. The archive KEEPS small negatives in
# other params (e.g. 260645), so do not extend this list without evidence.
CLIP_PARAMS = {"228228"}


def clip_negatives(path: Path) -> None:
    """Set negative values to 0 in place (header untouched)."""
    try:
        import numpy as np
        from eccodes import (codes_grib_new_from_file, codes_get_values,
                             codes_set_values, codes_write, codes_release)
    except ImportError as e:
        raise SystemExit(f"clipping needs the eccodes python module: {e}")
    tmp = path.with_suffix(".clip.tmp")
    with path.open("rb") as fin, tmp.open("wb") as fout:
        while True:
            gid = codes_grib_new_from_file(fin)
            if gid is None:
                break
            v = codes_get_values(gid)
            codes_set_values(gid, np.where(v < 0, 0.0, v))
            codes_write(gid, fout)
            codes_release(gid)
    tmp.replace(path)


def monthly_mean(daily_files: list[Path], gmbin: str, out: Path,
                 ndays_expected: int) -> bool:
    """grib_mean.x -k date over the daily sums -> monthly average."""
    args = [gmbin, "-k", "date"]
    for f in daily_files:
        args += ["-i", f.as_posix()]
    args += ["-o", out.as_posix(), "-n", str(len(daily_files))]
    try:
        run(args)
    except subprocess.CalledProcessError as e:
        print(f"  monthly mean failed: {(e.stderr or '')[:200]}")
        return False
    return True


def stamp_daily_sum_fc(f: Path, day: dt.date, out: Path) -> bool:
    """Set the 2-range template 8 (Accumulation of Accumulation) of an archived
    daily sum. Ported from Carlos's rules_correct_files/daily_sum_fc.

    Input: one daily sum carrying the header of its first operand (D-1 12Z
    step 18). Reference date/time = (D 00Z) - 12h; end of overall interval =
    (D 00Z) + 24h.
    """
    ref = dt.datetime(day.year, day.month, day.day) - dt.timedelta(hours=12)
    end = dt.datetime(day.year, day.month, day.day) + dt.timedelta(hours=24)
    rules = f"""
assert ( dataDate == {ref.strftime('%Y%m%d')} );
assert ( dataTime == {ref.hour*100} );
assert ( productDefinitionTemplateNumber == 8 );
assert ( significanceOfReferenceTime == 1 );
assert ( endStep == 18 );
set startStep=6;
assert ( numberOfTimeRange == 1 );
set yearOfEndOfOverallTimeInterval={end.year};
set monthOfEndOfOverallTimeInterval={end.month};
set dayOfEndOfOverallTimeInterval={end.day};
set hourOfEndOfOverallTimeInterval={end.hour};
set minuteOfEndOfOverallTimeInterval=0;
set secondOfEndOfOverallTimeInterval=0;
set numberOfTimeRange=2;
set typeOfStatisticalProcessing = {{1, 1}};
set typeOfTimeIncrement = {{1, 2}};
set indicatorOfUnitForTimeRange = {{1, 1}};
set lengthOfTimeRange = {{24, 12}};
set indicatorOfUnitForTimeIncrement = {{1, 255}};
set timeIncrement = {{12, 0}};
write;
"""
    rules_file = out.with_suffix(".rules")
    rules_file.write_text(rules)
    try:
        run(["grib_filter", "-o", out.as_posix(), rules_file.as_posix(),
             f.as_posix()])
    except subprocess.CalledProcessError as e:
        print(f"  daily stamp failed: {(e.stderr or e.stdout or '')[-300:]}")
        return False
    finally:
        rules_file.unlink(missing_ok=True)
    return True


def stamp_monthly_daysum_fc(f: Path, period: str, out: Path) -> bool:
    """Set the 3-range nested template 8 (Average of Accumulation of
    Accumulation) the archive uses. Ported from Carlos's monthly_daysum_fc rules.

    Reference date/time = (day01 00Z) - 12h ; end of overall interval =
    (lastday 00Z) + 24h = 00Z first of next month ; LTRM = (NDAYS-1)*24.
    """
    y, m = int(period[:4]), int(period[4:6])
    ndays = calendar.monthrange(y, m)[1]
    ref = dt.datetime(y, m, 1) - dt.timedelta(hours=12)
    end = dt.datetime(y, m, ndays) + dt.timedelta(hours=24)
    ltrm = (ndays - 1) * 24

    rules = f"""
assert ( dataDate == {ref.strftime('%Y%m%d')} );
assert ( dataTime == {ref.hour*100} );
assert ( productDefinitionTemplateNumber == 8 );
assert ( significanceOfReferenceTime == 1 );
assert ( endStep == 18 );
set startStep=6;
assert ( numberOfTimeRange == 1 );
set yearOfEndOfOverallTimeInterval={end.year};
set monthOfEndOfOverallTimeInterval={end.month};
set dayOfEndOfOverallTimeInterval={end.day};
set hourOfEndOfOverallTimeInterval={end.hour};
set minuteOfEndOfOverallTimeInterval=0;
set secondOfEndOfOverallTimeInterval=0;
set numberOfTimeRange=3;
set typeOfStatisticalProcessing = {{0, 1, 1}};
set typeOfTimeIncrement = {{1, 1, 2}};
set indicatorOfUnitForTimeRange = {{1, 1, 1}};
set lengthOfTimeRange = {{{ltrm}, 24, 12}};
set indicatorOfUnitForTimeIncrement = {{1, 1, 255}};
set timeIncrement = {{24, 12, 0}};
write;
"""
    rules_file = out.with_suffix(".rules")
    rules_file.write_text(rules)
    try:
        run(["grib_filter", "-o", out.as_posix(), rules_file.as_posix(),
             f.as_posix()])
    except subprocess.CalledProcessError as e:
        print(f"  stamp failed: {(e.stderr or '')[:300]}")
        return False
    finally:
        rules_file.unlink(missing_ok=True)
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--period", required=True, help="YYYYMM")
    ap.add_argument("--origin", required=True)
    ap.add_argument("--params", nargs="*", default=None,
                    help="params to process (default: all 23 accumulated)")
    ap.add_argument("--workdir", type=Path, default=Path("."),
                    help="dir for daily sums + monthly output")
    ap.add_argument("--gmbin", default="grib_mean.x")
    ap.add_argument("--keep-daily", action="store_true",
                    help="keep the per-day daily-sum files")
    ap.add_argument("--daily-only", action="store_true",
                    help="stop after daily sums")
    ap.add_argument("--allow-partial", action="store_true",
                    help="make a monthly mean even if some days are missing")
    ap.add_argument("--no-stage", action="store_true",
                    help="skip the up-front tape staging (data already cached)")
    ap.add_argument("--no-stamp", action="store_true",
                    help="skip the 3-range header stamp (leave raw monthly mean)")
    args = ap.parse_args()

    if len(args.period) != 6 or not args.period.isdigit():
        sys.exit("--period must be YYYYMM")
    params = args.params or ACCUM_PARAMS
    y, m = int(args.period[:4]), int(args.period[4:6])
    ndays = calendar.monthrange(y, m)[1]
    args.workdir.mkdir(parents=True, exist_ok=True)

    print(f"accumulated means: {args.period} {args.origin}  "
          f"{len(params)} param(s) x {ndays} days")

    if not args.no_stage:
        stage_month(args.origin, params, y, m)

    failed: list[str] = []
    for param in params:
        print(f"  {param}: daily sums")
        dailies = daily_sums(args.origin, param, y, m, args.workdir)
        got = len(dailies)
        print(f"    {param}: {got}/{ndays} daily sums")
        if args.daily_only or got == 0:
            continue
        if got != ndays and not args.allow_partial:
            print(f"    {param}: SKIPPED monthly mean, only {got}/{ndays} days "
                  f"(use --allow-partial to override)")
            failed.append(param)
            continue

        raw = args.workdir / f"monthly_accum_raw.{param}.sfc.{args.period}.grib2"
        if not monthly_mean(dailies, args.gmbin, raw, ndays):
            continue

        if param in CLIP_PARAMS:
            clip_negatives(raw)
            print(f"    {param}: negatives clipped to 0")

        if args.no_stamp:
            print(f"    {param}: raw monthly mean -> {raw.name} (unstamped)")
        else:
            out = args.workdir / f"mon_mean.fc.{param}.sfc.{args.period}.grib2"
            if stamp_monthly_daysum_fc(raw, args.period, out):
                print(f"    {param}: monthly mean (stamped) -> {out.name}")
                raw.unlink(missing_ok=True)

        if not args.keep_daily:
            for f in dailies:
                f.unlink(missing_ok=True)

    if failed:
        print(f"incomplete params: {' '.join(failed)}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())