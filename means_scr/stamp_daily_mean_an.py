#!/usr/bin/env python3
"""Stamp the daily-mean product definition onto computed daily AN means.

calc_means_clean.py writes one stack per param and level type,
means/daymeans.an.<param>.<lev>.<period>.grib2, holding one field per day (and
level). grib_mean.x only averages the values; the headers stay as in the
analysis input (template 0). The archive stores daily AN means as template 8.

Port of Carlos's rules_correct_files/daily_mean_an/grb_head_chng_daily_mean_an_rules
(grib_filter), per field:

    assert  dataTime == 0, productDefinitionTemplateNumber == 0,
            significanceOfReferenceTime == 1, dataDate in <period>
    set     productDefinitionTemplateNumber = 8
            {year,month,day,hour,minute,second}OfEndOfOverallTimeInterval
                = dataDate, 21:00:00
            numberOfMissingInStatisticalProcess = 0
            numberOfTimeRange = 1
            typeOfStatisticalProcessing = 0        (average)
            typeOfTimeIncrement = 1
            indicatorOfUnitForTimeRange = 1        (hours)
            lengthOfTimeRange = 21                 (00 to 21 UTC)
            indicatorOfUnitForTimeIncrement = 1
            timeIncrement = 3                      (3-hourly)

Writes means/day_mean.an.<param>.<lev>.<period>.grib2 next to each stack. The
stacks stay untouched (the monthly means are computed from them).

    stamp_daily_mean_an.py --period 201807 --means-dir $WORK/means [--params 167 130]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from eccodes import (codes_clone, codes_get, codes_grib_new_from_file,
                     codes_release, codes_set, codes_write)

END_HOUR = 21


def stat_keys(date: int) -> dict[str, int]:
    y, m, d = date // 10000, date // 100 % 100, date % 100
    return {
        "yearOfEndOfOverallTimeInterval": y,
        "monthOfEndOfOverallTimeInterval": m,
        "dayOfEndOfOverallTimeInterval": d,
        "hourOfEndOfOverallTimeInterval": END_HOUR,
        "minuteOfEndOfOverallTimeInterval": 0,
        "secondOfEndOfOverallTimeInterval": 0,
        "numberOfMissingInStatisticalProcess": 0,
        "numberOfTimeRange": 1,
        "typeOfStatisticalProcessing": 0,
        "typeOfTimeIncrement": 1,
        "indicatorOfUnitForTimeRange": 1,
        "lengthOfTimeRange": END_HOUR,
        "indicatorOfUnitForTimeIncrement": 1,
        "timeIncrement": 3,
    }


def stamp_file(src: Path, out: Path, period: str) -> int:
    """Stamp every field of src into out (via a temporary). Returns the count."""
    tmp = out.with_name(out.name + ".tmp")
    n = 0
    with src.open("rb") as fi, tmp.open("wb") as fo:
        while (g := codes_grib_new_from_file(fi)) is not None:
            try:
                date = codes_get(g, "dataDate")
                bad = []
                if str(date)[:6] != period:
                    bad.append(f"dataDate={date}")
                if codes_get(g, "dataTime") != 0:
                    bad.append(f"dataTime={codes_get(g, 'dataTime')}")
                if codes_get(g, "productDefinitionTemplateNumber") != 0:
                    bad.append("template={}".format(
                        codes_get(g, "productDefinitionTemplateNumber")))
                if codes_get(g, "significanceOfReferenceTime") != 1:
                    bad.append("significanceOfReferenceTime={}".format(
                        codes_get(g, "significanceOfReferenceTime")))
                if bad:
                    raise ValueError(f"field {n + 1}: " + ", ".join(bad))
                h = codes_clone(g)
                codes_set(h, "productDefinitionTemplateNumber", 8)
                for k, v in stat_keys(date).items():
                    codes_set(h, k, v)
                codes_write(h, fo)
                codes_release(h)
                n += 1
            finally:
                codes_release(g)
    tmp.replace(out)
    out.chmod(0o640)
    return n


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--period", required=True, help="YYYYMM")
    ap.add_argument("--means-dir", type=Path, required=True)
    ap.add_argument("--params", nargs="*", default=None,
                    help="only these paramIds (default: every stack)")
    ap.add_argument("--levtypes", default=None,
                    help="comma list: only these level types")
    a = ap.parse_args()
    if len(a.period) != 6 or not a.period.isdigit():
        sys.exit("--period must be YYYYMM")

    stacks = sorted(a.means_dir.glob(f"daymeans.an.*.{a.period}.grib2"))
    if a.params:
        stacks = [s for s in stacks if s.name.split(".")[2] in set(a.params)]
    if a.levtypes:
        keep = {s.strip() for s in a.levtypes.split(",")}
        stacks = [s for s in stacks if s.name.split(".")[3] in keep]
    if not stacks:
        sys.exit(f"no daymeans.an.*.{a.period}.grib2 in {a.means_dir}")
    print(f"stamping {len(stacks)} daily AN stacks for {a.period} "
          f"(template 8, 00-{END_HOUR} UTC)", flush=True)
    failed = 0
    for s in stacks:
        out = s.with_name(s.name.replace("daymeans.an.", "day_mean.an.", 1))
        try:
            n = stamp_file(s, out, a.period)
        except Exception as e:  # noqa: BLE001 - report and go on
            failed += 1
            out.with_name(out.name + ".tmp").unlink(missing_ok=True)
            print(f"  FAIL {s.name}: {e}", flush=True)
            continue
        print(f"  {s.name} -> {out.name} ({n} fields)", flush=True)
    print(f"done: {len(stacks) - failed}/{len(stacks)} stamped, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
