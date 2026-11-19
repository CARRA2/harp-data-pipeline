#!/usr/bin/env python3
"""Monthly means of the INSTANTANEOUS fc sfc products (78, 79, 260648, 260509).

These four are archived as stream=moda, type=fc but are plain means, not
accumulations. Recipe (Carlos's backlog/daily_mean_fc_sfc.sh +
rules_correct_files/monthly_mean_fc):

  1. DAILY MEAN: eight T+3 forecasts valid 00..21 UTC of the day, i.e. the
     21 UTC run of the day before plus the 00..18 UTC runs of the day, all
     step=3. grib_mean.x -k date,time -n 8.
  2. MONTHLY MEAN: grib_mean.x -k date -n NDAYS over the daily means.
  3. HEADER STAMP: template 8, single time range, average, 3-hourly,
     lengthOfTimeRange = NDAYS*24-3, end = last day 21 UTC. Input must be
     template 0 with forecastTime 3 and reference time (day01 00Z) - 3h.

260015 (precipitation type) is in Carlos's list but is not an archived monthly
product, so it is not fetched here.

Usage:
    calc_fc_insta_means.py --period 201807 --origin no-ar-cw \
        --workdir DIR --gmbin grib_mean.x [--keep-daily] [--no-stamp]

Output: DIR/mon_mean.fc.<param>.sfc.<period>.grib2 (one file per param).
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
import subprocess
import sys
from pathlib import Path

INSTA_PARAMS = ["78", "79", "260648", "260509"]


def run(cmd):
    return subprocess.run(cmd, check=True, capture_output=True, text=True)


def mars(request: str):
    return subprocess.run(["mars"], input=request, check=True,
                          capture_output=True, text=True)


def daily_mean(origin: str, params: list[str], day: dt.date, workdir: Path,
               gmbin: str) -> Path | None:
    td = day.strftime("%Y%m%d")
    yd = (day - dt.timedelta(days=1)).strftime("%Y%m%d")
    raw = workdir / f"fc_insta_raw_{td}.grib2"
    out = workdir / f"daily_mean_{origin}_fc_sfc_{td}.grib2"
    raw.unlink(missing_ok=True)
    com = (f"origin={origin},expver=prod,class=rr,stream=oper,type=fc,step=3,"
           f"levtype=sfc,param={'/'.join(params)}")
    req = f"""
retrieve, {com}, date={yd}, time=21, target="{raw.as_posix()}"
retrieve, {com}, date={td}, time=0/to/18/by/3, target="{raw.as_posix()}"
"""
    try:
        mars(req)
        run([gmbin, "-k", "date,time", "-i", raw.as_posix(),
             "-o", out.as_posix(), "-n", "8"])
    except subprocess.CalledProcessError as e:
        print(f"    {td}: failed: {(e.stderr or e.stdout or '')[-300:]}")
        return None
    finally:
        raw.unlink(missing_ok=True)
    return out if out.exists() and out.stat().st_size > 0 else None


def stamp_monthly_mean_fc(f: Path, period: str, out: Path) -> bool:
    y, m = int(period[:4]), int(period[4:6])
    ndays = calendar.monthrange(y, m)[1]
    ref = dt.datetime(y, m, 1) - dt.timedelta(hours=3)
    rules = f"""
assert ( dataDate == {ref.strftime('%Y%m%d')} );
assert ( dataTime == {ref.hour * 100} );
assert ( productDefinitionTemplateNumber == 0 );
assert ( significanceOfReferenceTime == 1 );
assert ( forecastTime == 3 );
set productDefinitionTemplateNumber=8;
set yearOfEndOfOverallTimeInterval={y};
set monthOfEndOfOverallTimeInterval={m};
set dayOfEndOfOverallTimeInterval={ndays};
set hourOfEndOfOverallTimeInterval=21;
set minuteOfEndOfOverallTimeInterval=0;
set secondOfEndOfOverallTimeInterval=0;
set numberOfMissingInStatisticalProcess=0;
set numberOfTimeRange=1;
set typeOfStatisticalProcessing=0;
set typeOfTimeIncrement=1;
set indicatorOfUnitForTimeRange=1;
set lengthOfTimeRange={ndays * 24 - 3};
set indicatorOfUnitForTimeIncrement=1;
set timeIncrement=3;
write;
"""
    rules_file = out.with_suffix(".rules")
    rules_file.write_text(rules)
    try:
        run(["grib_filter", "-o", out.as_posix(), rules_file.as_posix(),
             f.as_posix()])
    except subprocess.CalledProcessError as e:
        print(f"  stamp failed: {(e.stderr or e.stdout or '')[-300:]}")
        return False
    finally:
        rules_file.unlink(missing_ok=True)
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--period", required=True, help="YYYYMM")
    ap.add_argument("--origin", required=True)
    ap.add_argument("--params", nargs="*", default=None)
    ap.add_argument("--workdir", type=Path, default=Path("."))
    ap.add_argument("--gmbin", default="grib_mean.x")
    ap.add_argument("--keep-daily", action="store_true")
    ap.add_argument("--no-stamp", action="store_true")
    args = ap.parse_args()

    if len(args.period) != 6 or not args.period.isdigit():
        sys.exit("--period must be YYYYMM")
    params = args.params or INSTA_PARAMS
    y, m = int(args.period[:4]), int(args.period[4:6])
    ndays = calendar.monthrange(y, m)[1]
    args.workdir.mkdir(parents=True, exist_ok=True)

    print(f"instantaneous fc means: {args.period} {args.origin}  "
          f"params {'/'.join(params)} x {ndays} days")
    dailies = []
    for d in range(1, ndays + 1):
        f = daily_mean(args.origin, params, dt.date(y, m, d), args.workdir,
                       args.gmbin)
        if f is not None:
            dailies.append(f)
    print(f"  {len(dailies)}/{ndays} daily means")
    if len(dailies) != ndays:
        print(f"  incomplete month ({len(dailies)}/{ndays} days); no monthly mean made")
        return 1

    raw = args.workdir / f"monthly_fc_insta_raw.sfc.{args.period}.grib2"
    cmd = [args.gmbin, "-k", "date"]
    for f in dailies:
        cmd += ["-i", f.as_posix()]
    cmd += ["-o", raw.as_posix(), "-n", str(len(dailies))]
    try:
        run(cmd)
    except subprocess.CalledProcessError as e:
        print(f"  monthly mean failed: {(e.stderr or e.stdout or '')[-300:]}")
        return 1

    final = raw
    if not args.no_stamp:
        final = args.workdir / f"monthly_fc_insta.sfc.{args.period}.grib2"
        if not stamp_monthly_mean_fc(raw, args.period, final):
            return 1
        raw.unlink(missing_ok=True)

    # one file per param, same naming as the other monthly means
    template = (args.workdir /
                f"mon_mean.fc.[paramId].sfc.{args.period}.grib2").as_posix()
    run(["grib_copy", final.as_posix(), template])
    final.unlink(missing_ok=True)
    for p in params:
        f = args.workdir / f"mon_mean.fc.{p}.sfc.{args.period}.grib2"
        print(f"  {p}: {'monthly mean -> ' + f.name if f.exists() else 'MISSING'}")

    if not args.keep_daily:
        for f in dailies:
            f.unlink(missing_ok=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
