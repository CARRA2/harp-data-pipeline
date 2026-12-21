#!/usr/bin/env python3
"""Write the nhx archive script for one period: only fields MARS lacks.

1. Asks MARS what is missing right now (find_gaps.py, completeness templates).
2. For every missing field that we have computed, copies exactly that field into
   a source file under WORK/archive_src/ (one file per MARS archive request).
3. Writes WORK/archive_<period>_<origin>_as_nhx.sh. For each request it
     - lists the same fields in MARS first and SKIPS the request if any exist
       (someone filled them meanwhile: never archive twice),
     - archives with the keys production used (archive_data_for_nhx_correct.sh),
       EXPECT = number of fields in the source file,
     - lists again and reports if the count is not what was archived.

Requests are exact: every request is params x levels x one date, all of them
missing, so the existence check before archiving can never block a field that
is really missing (a day with 130 missing at all levels and 131 at one level
becomes two requests). Missing fields we have no product for yet (min/max,
daily FC instantaneous) are reported, not scheduled. Wind direction and deferred params are never scheduled.

Usage:
    gen_archive.py --period 199501 --origin no-ar-cw --workdir $WORK \
        --templates missing_data/mars_templates_carra1
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import sys
from pathlib import Path

from eccodes import (codes_get, codes_grib_new_from_file, codes_release,
                     codes_write)

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "means_scr"))
import find_gaps  # noqa: E402

ACCUM = {"228228", "235015", "260645", "174008", "260430", "260259", "235072",
         "146", "147", "235019", "235071", "47", "260264", "176", "169", "210",
         "177", "175", "211", "178", "179", "235017", "235018"}
INSTA = {"78", "79", "260648", "260509"}
MINMAX = {"49", "201", "202", "260646", "260647"}


def product(item: dict, period: str):
    """(family, file pattern, TIME, STEP) for a missing item, or None if we do
    not produce it yet. File pattern may contain {param}, {lev}."""
    s, t, p = item["stream"], item["type"], item["param"]
    if s == "moda" and t == "an":
        return "moda_an", "mon_mean.an.{param}.{lev}." + period + ".grib2", "0000", "0"
    if s == "moda" and t == "fc" and p in ACCUM:
        return "moda_fc_acc", "mon_mean.fc.{param}.sfc." + period + ".grib2", "1200", None
    if s == "moda" and t == "fc" and p in INSTA:
        return "moda_fc_insta", "mon_mean.fc.{param}.sfc." + period + ".grib2", "2100", "3"
    if s == "dame" and t == "fc" and p in ACCUM:
        return "dame_fc_acc", "day_sum.fc.{param}.sfc." + period + ".grib2", "1200", "18"
    if s == "dame" and t == "an":
        return "dame_an", "day_mean.an.{param}.{lev}." + period + ".grib2", "0000", "0"
    return None          # daily FC insta/ptype, min/max: not built yet


def status_of(stream: str, param: str) -> str:
    """Same rules as find_gaps.summarise."""
    if param in find_gaps.WIND_DIR:
        return "excluded (wind direction)"
    if param in find_gaps.DEFERRED:
        return "deferred"
    return find_gaps.NOT_FILLED.get((stream, param), "fill")


def ids_in(src: Path) -> set[str]:
    """paramIds present in a product file (as this eccodes reads them)."""
    ids = set()
    with src.open("rb") as fh:
        while (g := codes_grib_new_from_file(fh)) is not None:
            ids.add(str(codes_get(g, "paramId")))
            codes_release(g)
    return ids


def select(src: Path, want, out_fh) -> int:
    """Copy messages of src for which want(gid) is true. Returns the count."""
    n = 0
    with src.open("rb") as fh:
        while True:
            g = codes_grib_new_from_file(fh)
            if g is None:
                break
            if want(g):
                codes_write(g, out_fh)
                n += 1
            codes_release(g)
    return n


MAX_FIELDS = 3000   # per archive request (a month of model levels is ~22,000)


def date_list(dates: list[str]) -> str:
    """MARS DATE value: d1/TO/dN for a run of consecutive days, else a list."""
    ds = sorted(dates)
    if len(ds) > 2:
        f = "%Y%m%d"
        d0 = dt.datetime.strptime(ds[0], f)
        if all(dt.datetime.strptime(d, f) == d0 + dt.timedelta(days=i) for i, d in enumerate(ds)):
            return f"{ds[0]}/TO/{ds[-1]}"
    return "/".join(ds)


def plan(results: list[dict], period: str, origin: str, means: Path,
         srcdir: Path, max_fields: int = MAX_FIELDS):
    """Group the exact missing fields into archive requests and write their
    sources. results: find_gaps.check_template results. Returns
    (requests, unavailable)."""
    # (stream, type, levtype, param) -> {date: {level or None}}
    miss: dict[tuple, dict[str, set]] = {}
    for r in results:
        for x in r["missing"]:
            k = (r["stream"], r["type"], r["levtype"], x["param"])
            for d in x["dates"]:
                miss.setdefault(k, {}).setdefault(d, set()).add(x["level"])

    units: dict[tuple, list] = {}
    unavailable = []
    for (stream, typ, lev, param), bydate in sorted(miss.items()):
        it = {"stream": stream, "type": typ, "levtype": lev, "param": param}
        if status_of(stream, param) != "fill":
            continue
        pr = product(it, period)
        if pr is None:
            unavailable.append((it, "no product built yet"))
            continue
        _, pat, time, step = pr
        f = means / pat.format(param=param, lev=lev)
        if not f.exists():
            unavailable.append((it, f"not computed ({f.name})"))
            continue
        for d, lvs in bydate.items():
            levels = tuple(sorted((x for x in lvs if x is not None), key=int))
            units.setdefault((stream, typ, lev, d, time, step, levels), []).append((f, param))

    # 1. per date: the exact block of fields we have (params x levels, all missing)
    blocks: dict[tuple, list] = {}       # (.., levels, params) -> [(date, bytes)]
    for (stream, typ, lev, d, time, step, levels), parts in sorted(units.items()):
        lvset = {int(x) for x in levels} or None
        exp = len(levels) or 1                 # fields per param in this request
        if stream == "dame" and typ == "fc" and time == "1200":
            # daily fc sums carry their reference date, D-1
            dsel = int((dt.datetime.strptime(d, "%Y%m%d")
                        - dt.timedelta(days=1)).strftime("%Y%m%d"))
        elif stream == "dame":
            dsel = int(d)
        else:
            dsel = None                        # monthly files hold one month
        buf = io.BytesIO()
        params_in: list[str] = []
        for f, param in parts:
            def want(g, param=param, lvset=lvset, dsel=dsel):
                if str(codes_get(g, "paramId")) != param:
                    return False
                if lvset is not None and codes_get(g, "level") not in lvset:
                    return False
                if dsel is not None and codes_get(g, "dataDate") != dsel:
                    return False
                return True
            one = io.BytesIO()
            got = select(f, want, one)
            if got == 0:
                other = ids_in(f) - {param}
                why = (f"{f.name} encodes paramId {'/'.join(sorted(other))}, "
                       f"not {param}: NOT archived, check eccodes version"
                       if other and param not in ids_in(f)
                       else f"not computed for {d}")
                unavailable.append(({"stream": stream, "type": typ,
                                     "levtype": lev, "param": param}, why))
                continue
            if got != exp:      # keep every request a full params x levels block
                unavailable.append(({"stream": stream, "type": typ, "levtype": lev,
                                     "param": param},
                                    f"only {got} of {exp} levels computed for {d}"))
                continue
            buf.write(one.getvalue())
            params_in.append(param)
        if not params_in:
            continue
        key = (stream, typ, lev, time, step, levels, tuple(sorted(params_in, key=int)))
        blocks.setdefault(key, []).append((d, buf.getvalue()))

    # 2. days with the same block form one hypercube (params x levels x dates):
    #    one archive request for all of them, split only to stay under max_fields
    #    (MARS team: few, larger requests; ARCHIVE and LIST slots are scarce)
    reqs = []
    if srcdir is not None:                 # None: --check, plan only, write nothing
        srcdir.mkdir(parents=True, exist_ok=True)
    seq: dict[tuple, int] = {}
    for (stream, typ, lev, time, step, levels, params), days in sorted(blocks.items()):
        per_day = len(params) * (len(levels) or 1)
        chunk = max(1, max_fields // per_day)
        days = sorted(days)
        for i in range(0, len(days), chunk):
            part = days[i:i + chunk]
            dates = [d for d, _ in part]
            base = (stream, typ, lev, time)
            seq[base] = seq.get(base, 0) + 1
            src = None
            if srcdir is not None:
                src = srcdir / f"{stream}_{typ}_{lev}_{time}_{seq[base]:02d}_{dates[0]}.grib2"
                with src.open("wb") as fo:
                    for _, data in part:
                        fo.write(data)
                src.chmod(0o640)
            reqs.append({"stream": stream, "type": typ, "levtype": lev,
                         "date": date_list(dates), "ndates": len(dates),
                         "time": time, "step": step, "params": list(params),
                         "levels": list(levels), "source": src,
                         "expect": per_day * len(dates)})
    return reqs, unavailable


def mars_keys(r: dict, origin: str, for_list: bool = False) -> str:
    """Request keys. The archive uses production's keys (incl. TIME/STEP);
    the existence check omits TIME/STEP so a field indexed under other
    time/step values still counts as existing (never archive twice)."""
    lines = [f"    DATE       = {r['date']},"]
    if not for_list:
        lines.append(f"    TIME       = {r['time']},")
    lines.append(f"    ORIGIN     = {origin},")
    if r["step"] is not None and not for_list:
        lines.append(f"    STEP       = {r['step']},")
    if r["levels"]:
        lines.append(f"    LEVELIST   = {'/'.join(r['levels'])},")
    lines += [f"    PARAM      = {'/'.join(r['params'])},",
              "    EXPVER     = prod,",
              "    CLASS      = RR,",
              f"    LEVTYPE    = {r['levtype'].upper()},",
              f"    TYPE       = {r['type'].upper()},",
              f"    STREAM     = {r['stream'].upper()}"]
    return "\n".join(lines)


def script(reqs, period, origin) -> str:
    out = [
        "#!/usr/bin/env bash",
        f"#SBATCH --job-name=carra_archive_{period}",
        "#SBATCH --time=12:00:00",
        "#SBATCH --output=%x.%j.out",
        "#SBATCH --error=%x.%j.out",
        f"# GENERATED by gen_archive.py for {period} {origin}. RUN AS nhx.",
        "# Archives only fields MARS lacked at generation time; every request is",
        "# re-checked first and skipped if any of its fields now exist.",
        "set -uo pipefail",
        "module load ecmwf-toolbox",
        "MARS_DATABASE=marser",
        "done=0; skipped=0; failed=0",
        "",
        "entries() {  # MARS list request on stdin -> number of entries (or -1)",
        "  local o; o=$(mars 2>&1)",
        "  echo \"$o\" | grep -q ' ERROR ' && { echo -1; return; }",
        "  echo \"$o\" | sed -n 's/^Entries *: *\\([0-9,]*\\).*/\\1/p' | tr -d , | tail -1",
        "}",
        "",
    ]
    for i, r in enumerate(reqs, 1):
        keys = mars_keys(r, origin)
        lst = "list, database=$MARS_DATABASE,\n" + mars_keys(r, origin, for_list=True)
        out += [
            f"# --- {i}/{len(reqs)}: {r['stream']} {r['type']} {r['levtype']} {r['date']} "
            f"({r['expect']} fields)",
            "n=$(entries <<EOF", lst, "EOF", ")",
            "if [ \"$n\" != \"0\" ]; then",
            f"  echo \"SKIP {i}: {r['stream']} {r['type']} {r['levtype']} {r['date']}: "
            "MARS already has $n of these fields (or list failed)\"",
            "  skipped=$((skipped+1))",
            "else",
            "  mars <<EOF",
            f"archive, source=\"{r['source']}\", database=$MARS_DATABASE,",
            keys + ",",
            f"    EXPECT     = {r['expect']}",
            "EOF",
            "  n=$(entries <<EOF", lst, "EOF", "  )",
            f"  if [ \"$n\" = \"{r['expect']}\" ]; then done=$((done+1)); "
            f"echo \"OK {i}: {r['expect']} fields\"",
            f"  else failed=$((failed+1)); echo \"FAIL {i}: MARS lists $n, expected {r['expect']}\"; fi",
            "fi",
            "",
        ]
    out += [
        f"echo \"archive {period} {origin}: done=$done skipped=$skipped failed=$failed "
        f"of {len(reqs)} requests\"",
        "[ \"$failed\" -eq 0 ] && [ \"$skipped\" -eq 0 ]",
    ]
    return "\n".join(out) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--period", required=True)
    ap.add_argument("--origin", required=True)
    ap.add_argument("--workdir", type=Path, required=True)
    ap.add_argument("--templates", type=Path, required=True)
    ap.add_argument("--max-fields", type=int, default=MAX_FIELDS,
                    help=f"most fields per archive request (default {MAX_FIELDS})")
    ap.add_argument("--check", action="store_true",
                    help="only count what would be archived (writes nothing): 0 "
                         "means every field we computed is in MARS")
    a = ap.parse_args()

    tmpls = sorted(a.templates.glob("mars_request_*"))
    results = [find_gaps.check_template(t, a.period, a.origin) for t in tmpls]
    work = a.workdir.resolve()
    if not a.check:      # sources of an earlier run of this month: start clean
        for f in (work / "archive_src").glob("*.grib2"):
            f.unlink()
    reqs, unavailable = plan(results, a.period, a.origin, work / "means",
                             None if a.check else work / "archive_src", a.max_fields)
    if a.check:
        print(f"{len(reqs)} archive requests, {sum(r['expect'] for r in reqs)} fields "
              f"still to archive (check only)")
        return 0

    path = work / f"archive_{a.period}_{a.origin}_as_nhx.sh"
    if reqs:
        path.write_text(script(reqs, a.period, a.origin))
        path.chmod(0o750)
    else:                       # nothing to archive: leave no script for nhx
        path.unlink(missing_ok=True)
    print(f"{len(reqs)} archive requests, {sum(r['expect'] for r in reqs)} fields -> {path}")
    for r in reqs[:3]:
        print(f"  e.g. {r['stream']} {r['type']} {r['levtype']} {r['date']} "
              f"time={r['time']} step={r['step']} params={len(r['params'])} "
              f"expect={r['expect']}")
    groups: dict[str, int] = {}
    for it, why in unavailable:
        k = f"{it['stream']} {it['type']} {it['levtype']}: {why}"
        groups[k] = groups.get(k, 0) + 1
    for k, n in sorted(groups.items()):
        print(f"  not scheduled ({n} param(s)): {k}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
