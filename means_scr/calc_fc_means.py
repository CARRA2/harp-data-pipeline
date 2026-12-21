#!/usr/bin/env python3
"""The 27 FC sfc monthly means, computed locally from the fetched input files.

Inputs (written by retrieve2.sh, see gen_mars_fetch.py):
    FC_ACC_SFC_<period>.grb    23 accumulated params, 00/12 UTC runs, steps 6/12/18
    FC_INSTA_SFC_<period>.grb  4 instantaneous params, all 8 runs, step 3
both starting the day before the month.

This reproduces the MARS-based recipe that was validated against the archive
(calc_accum_means.py / calc_fc_insta_means.py), without any MARS requests:

  accumulated  : daily = (D-1 12Z s18 - D-1 12Z s12) + (D 00Z s18 - D 00Z s06)
                       + (D 12Z s12 - D 12Z s06)
                 monthly = mean of the daily sums; 228228 negatives -> 0;
                 3-range template-8 stamp (stamp_monthly_daysum_fc)
  instantaneous: daily = mean of the 8 T+3 forecasts valid 00..21 UTC
                 (D-1 21Z run, D 00..18Z runs)
                 monthly = mean of the daily means; single-range template-8 stamp
                 (stamp_monthly_mean_fc)

Intermediate results are packed exactly as the old chain packed them (each
daily field and the monthly mean are written into a GRIB message and read back),
so rounding matches what MARS compute and grib_mean.x produced. The header of
each output comes from the same source field the old chain inherited it from.

A month is only produced if every day is complete; otherwise the param is
reported and the script exits non-zero.

Usage:
    calc_fc_means.py --period 201807 --workdir $WORK [--outdir $WORK/means]
                     [--params 228228 78 ...]
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
import subprocess
import sys
from pathlib import Path

import numpy as np
from eccodes import (codes_clone, codes_get, codes_get_values,
                     codes_grib_new_from_file, codes_release, codes_set,
                     codes_set_values, codes_write)

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from calc_accum_means import (ACCUM_PARAMS, CLIP_PARAMS,  # noqa: E402
                              stamp_daily_sum_fc, stamp_monthly_daysum_fc)
from calc_fc_insta_means import INSTA_PARAMS, stamp_monthly_mean_fc  # noqa: E402


# Missing-value marker used while reading/writing (same as grib_mean.x), so a
# real value can never be mistaken for "missing". In memory missing is NaN.
RMISS = -1.38e31

# MARS `compute` writes its result at 24 bits/value with
# generatingProcessIdentifier=255 whatever the inputs had; the old chain kept
# both through grib_mean, so the archived accumulated means carry them too.
ACC_PACKING = {"bitsPerValue": 24, "generatingProcessIdentifier": 255}


def ymd(d: dt.date) -> int:
    return int(d.strftime("%Y%m%d"))


def split_by_param(src: Path, outdir: Path, tag: str) -> None:
    """One pass over the input file, one small file per param."""
    outdir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["grib_copy", src.as_posix(),
                    (outdir / f"{tag}.[paramId].grb").as_posix()],
                   check=True, capture_output=True, text=True)


def load(path: Path, key, want):
    """Read one param's file. Returns ({key: values}, {key: gid}) where gids are
    kept only for keys in `want` (the header templates); others are released."""
    vals, gids = {}, {}
    with path.open("rb") as fh:
        while True:
            g = codes_grib_new_from_file(fh)
            if g is None:
                break
            k = key(g)
            codes_set(g, "missingValue", RMISS)
            v = codes_get_values(g).astype(np.float64)
            v[v == RMISS] = np.nan
            vals[k] = v
            if k in want:
                gids[k] = g
            else:
                codes_release(g)
    return vals, gids


def _encode(tmpl, v: np.ndarray, keys: dict | None):
    """Clone the template, apply header keys, and set values (NaN = missing)."""
    g = codes_clone(tmpl)
    for k, x in (keys or {}).items():
        codes_set(g, k, x)
    miss = np.isnan(v)
    if miss.any() or codes_get(g, "bitmapPresent"):
        codes_set(g, "bitmapPresent", 1)
        codes_set(g, "missingValue", RMISS)
    codes_set_values(g, np.where(miss, RMISS, v))
    return g


def pack(tmpl, v: np.ndarray, keys: dict | None = None) -> np.ndarray:
    """Round-trip through GRIB packing, as the old chain wrote every
    intermediate field to GRIB. Missing points stay NaN."""
    g = _encode(tmpl, v, keys)
    codes_set(g, "missingValue", RMISS)
    out = codes_get_values(g).astype(np.float64)
    codes_release(g)
    out[out == RMISS] = np.nan
    return out


def write(tmpl, v: np.ndarray, path: Path, keys: dict | None = None) -> None:
    g = _encode(tmpl, v, keys)
    with path.open("wb") as fh:
        codes_write(g, fh)
    codes_release(g)


def gm_mean(fields: list[np.ndarray]) -> np.ndarray:
    """grib_mean.x's average: per grid point over the inputs present there,
    with its incremental formula (x += (v - x) / n); missing only where no
    input is present."""
    x = np.zeros_like(fields[0])
    n = np.zeros(fields[0].shape)
    for v in fields:
        ok = ~np.isnan(v)
        n[ok] += 1
        x[ok] += (v[ok] - x[ok]) / n[ok]
    x[n == 0] = np.nan
    return x


MIN_DAYS = 27   # agreed minimum number of days for a monthly mean


def template_for(gids: dict, tkey: tuple, ref_date: int):
    """Header template of the monthly mean: day 1's field (as the old chain).
    If that one is missing, a clone of another day's field of the same kind,
    re-dated to day 1's reference date (the stamps assert that date)."""
    if tkey in gids:
        return gids[tkey], False
    if not gids:
        return None, False
    g = codes_clone(next(iter(gids.values())))
    codes_set(g, "dataDate", ref_date)
    return g, True


# Params whose archived DAILY sums have negatives set to 0. Unknown until the
# daily sums are validated against the archive (202307); start with none.
DAILY_CLIP_PARAMS: set[str] = set()


def accum_param(param, split, days, d0, period, outdir, tmp,
                daily: bool = False, monthly: bool = True,
                min_days: int = MIN_DAYS) -> str:
    """Returns "ok", "skipped" (monthly: fewer than min_days days) or "failed"."""
    f = split / f"acc.{param}.grb"
    if not f.exists():
        print(f"  {param}: no input fields")
        return "failed"
    key = lambda g: (codes_get(g, "dataDate"), codes_get(g, "dataTime"),
                     codes_get(g, "endStep"))
    # each day's sum carries the header of its first operand (D-1 12Z step 18),
    # as MARS compute did; the monthly mean carries day 1's.
    tkeys = {(ymd(d - dt.timedelta(days=1)), 1200, 18) for d in days}
    tkey = (ymd(d0), 1200, 18)
    vals, gids = load(f, key, tkeys)
    tmpl, cloned = template_for(gids, tkey, ymd(d0))
    if tmpl is None:
        print(f"  {param}: no usable input fields")
        return "failed"
    dailies, missing, day_files = [], [], []
    for d in days:
        yd, td = ymd(d - dt.timedelta(days=1)), ymd(d)
        need = [(yd, 1200, 18), (yd, 1200, 12), (td, 0, 18), (td, 0, 6),
                (td, 1200, 12), (td, 1200, 6)]
        if any(k not in vals for k in need):
            missing.append(td)
            continue
        a, b, c, e, f_, g = (vals[k] for k in need)
        # MARS compute: any missing operand -> missing (NaN propagates)
        dtmpl = gids[need[0]]
        dsum = pack(dtmpl, (a - b) + (c - e) + (f_ - g), ACC_PACKING)
        dailies.append(dsum)
        if daily:
            v = np.where(dsum < 0, 0.0, dsum) if param in DAILY_CLIP_PARAMS else dsum
            raw = tmp / f"raw.day.{param}.{td}.grib2"
            stamped = tmp / f"day.{param}.{td}.grib2"
            write(dtmpl, v, raw, ACC_PACKING)
            if stamp_daily_sum_fc(raw, d, stamped):
                day_files.append(stamped)
            else:
                missing.append(td)
            raw.unlink(missing_ok=True)
    result = "ok"
    # daily sums are independent per day: write every complete day even if
    # others are missing (their source data is not in MARS)
    if daily and day_files:
        out = outdir / f"day_sum.fc.{param}.sfc.{period}.grib2"
        with out.open("wb") as fo:
            for df in day_files:
                fo.write(df.read_bytes())
    for df in day_files:
        df.unlink(missing_ok=True)
    if monthly and len(dailies) < min_days:
        result = "skipped"
    elif monthly:
        m = pack(tmpl, gm_mean(dailies), ACC_PACKING)
        if param in CLIP_PARAMS:
            m = np.where(m < 0, 0.0, m)          # NaN stays NaN
        raw = tmp / f"raw.fc.{param}.{period}.grib2"
        write(tmpl, m, raw, ACC_PACKING)
        out = outdir / f"mon_mean.fc.{param}.sfc.{period}.grib2"
        result = "ok" if stamp_monthly_daysum_fc(raw, period, out) else "failed"
        raw.unlink(missing_ok=True)
    for g_ in gids.values():
        codes_release(g_)
    if cloned:
        codes_release(tmpl)
    note = (f"monthly mean from {len(dailies)}/{len(days)} days" if monthly and result == "ok"
            and missing else f"monthly skipped, {len(dailies)}/{len(days)} days "
            f"(minimum {min_days})" if result == "skipped" else "")
    print(f"  {param}: {result.upper() if result == 'failed' else result}"
          + (f"  missing days {missing}" if missing else "")
          + (f"  [{note}]" if note else ""), flush=True)
    return result


def insta_param(param, split, days, d0, period, outdir, tmp,
                min_days: int = MIN_DAYS) -> str:
    """Returns "ok", "skipped" (fewer than min_days days) or "failed"."""
    f = split / f"insta.{param}.grb"
    if not f.exists():
        print(f"  {param}: no input fields")
        return "failed"
    key = lambda g: (codes_get(g, "dataDate"), codes_get(g, "dataTime"))
    tkey = (ymd(d0), 2100)                # header the old chain inherited
    tkeys = {(ymd(d - dt.timedelta(days=1)), 2100) for d in days}
    vals, gids = load(f, key, tkeys)
    tmpl, cloned = template_for(gids, tkey, ymd(d0))
    if tmpl is None:
        print(f"  {param}: no usable input fields")
        return "failed"
    dailies, missing = [], []
    for d in days:
        yd, td = ymd(d - dt.timedelta(days=1)), ymd(d)
        need = [(yd, 2100)] + [(td, h) for h in range(0, 1900, 300)]
        if any(k not in vals for k in need):
            missing.append(td)
            continue
        dailies.append(pack(tmpl, gm_mean([vals[k] for k in need])))
    if len(dailies) < min_days:
        result = "skipped"
    else:
        m = pack(tmpl, gm_mean(dailies))
        raw = tmp / f"raw.fc.{param}.{period}.grib2"
        write(tmpl, m, raw)
        out = outdir / f"mon_mean.fc.{param}.sfc.{period}.grib2"
        result = "ok" if stamp_monthly_mean_fc(raw, period, out) else "failed"
        raw.unlink(missing_ok=True)
    for g_ in gids.values():
        codes_release(g_)
    if cloned:
        codes_release(tmpl)
    note = (f"from {len(dailies)}/{len(days)} days" if result == "ok" and missing
            else f"skipped, {len(dailies)}/{len(days)} days (minimum {min_days})"
            if result == "skipped" else "")
    print(f"  {param}: {result.upper() if result == 'failed' else result}"
          + (f"  missing days {missing}" if missing else "")
          + (f"  [{note}]" if note else ""), flush=True)
    return result


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--period", required=True, help="YYYYMM")
    ap.add_argument("--workdir", type=Path, required=True,
                    help="period dir holding FC_ACC_SFC_/FC_INSTA_SFC_<period>.grb")
    ap.add_argument("--outdir", type=Path, default=None,
                    help="where mon_mean.fc.* go (default WORKDIR/means)")
    ap.add_argument("--params", nargs="*", default=None,
                    help="subset of the 27 (default: all)")
    ap.add_argument("--daily", action="store_true",
                    help="also write the daily sums (dame) of the accumulated "
                         "params: OUTDIR/day_sum.fc.<param>.sfc.<period>.grib2")
    ap.add_argument("--no-monthly", action="store_true",
                    help="skip the monthly means")
    ap.add_argument("--min-days", type=int, default=MIN_DAYS,
                    help=f"fewest days a monthly mean may be built from (default {MIN_DAYS})")
    args = ap.parse_args()

    p = args.period
    y, m = int(p[:4]), int(p[4:6])
    ndays = calendar.monthrange(y, m)[1]
    days = [dt.date(y, m, d) for d in range(1, ndays + 1)]
    d0 = days[0] - dt.timedelta(days=1)
    outdir = args.outdir or args.workdir / "means"
    outdir.mkdir(parents=True, exist_ok=True)
    tmp = args.workdir / "_fc_tmp"
    split = tmp / "split"

    want = set(args.params) if args.params else None
    acc = [q for q in ACCUM_PARAMS if not want or q in want]
    ins = [q for q in INSTA_PARAMS if not want or q in want]

    res: dict[str, str] = {}
    if acc:
        src = args.workdir / f"FC_ACC_SFC_{p}.grb"
        if not src.exists():
            sys.exit(f"missing input {src}")
        print(f"accumulated: {len(acc)} params x {ndays} days", flush=True)
        split_by_param(src, split, "acc")
        for q in acc:
            res[q] = accum_param(q, split, days, d0, p, outdir, tmp, daily=args.daily,
                                 monthly=not args.no_monthly, min_days=args.min_days)
    if ins and not args.no_monthly:
        src = args.workdir / f"FC_INSTA_SFC_{p}.grb"
        if not src.exists():
            sys.exit(f"missing input {src}")
        print(f"instantaneous: {len(ins)} params x {ndays} days", flush=True)
        split_by_param(src, split, "insta")
        for q in ins:
            res[q] = insta_param(q, split, days, d0, p, outdir, tmp, args.min_days)

    for f in split.glob("*.grb"):
        f.unlink()
    for d in (split, tmp):
        try:
            d.rmdir()
        except OSError:
            pass
    failed = [q for q, r in res.items() if r == "failed"]
    skipped = [q for q, r in res.items() if r == "skipped"]
    print(f"done: {len(res) - len(failed) - len(skipped)}/{len(res)} FC params ok, "
          f"{len(skipped)} monthly skipped (fewer than {args.min_days} days) in {outdir}")
    if skipped:
        print(f"SKIPPED: {' '.join(skipped)}")
    if failed:
        print(f"FAILED: {' '.join(failed)}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
