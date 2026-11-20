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

Missing fields we have no product for yet (e.g. daily AN means) are reported,
not scheduled. Wind direction and deferred params are never scheduled.

Usage:
    gen_archive.py --period 199501 --origin no-ar-cw --workdir $WORK \
        --templates missing_data/mars_templates_carra1
"""
from __future__ import annotations

import argparse
import datetime as dt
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
    return None          # daily AN, daily FC insta/ptype, min/max: not built yet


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


def plan(items: list[dict], period: str, origin: str, means: Path,
         srcdir: Path):
    """Group missing fields into archive requests and write their sources.
    Returns (requests, unavailable)."""
    units: dict[tuple, dict] = {}
    unavailable = []
    for it in items:
        if it["status"] != "fill":
            continue
        pr = product(it, period)
        if pr is None:
            unavailable.append((it, "no product built yet"))
            continue
        fam, pat, time, step = pr
        f = means / pat.format(param=it["param"], lev=it["levtype"])
        if not f.exists():
            unavailable.append((it, f"not computed ({f.name})"))
            continue
        dates = it["dates"] if it["stream"] == "dame" else [f"{period}01"]
        for d in dates:
            key = (it["stream"], it["type"], it["levtype"], d, time, step)
            u = units.setdefault(key, {"parts": [], "params": [], "levels": set()})
            u["parts"].append((f, it["param"], it["levels"], d))
            u["params"].append(it["param"])
            if it["levels"]:
                u["levels"].update(it["levels"])

    reqs = []
    srcdir.mkdir(parents=True, exist_ok=True)
    for (stream, typ, lev, d, time, step), u in sorted(units.items()):
        src = srcdir / f"{stream}_{typ}_{lev}_{d}_{time}.grib2"
        n = 0
        params_in: list[str] = []
        levels_in: set[str] = set()
        with src.open("wb") as fo:
            for f, param, levels, day in u["parts"]:
                lvset = {int(x) for x in levels} if levels else None
                # daily fields carry their reference date (D-1) for fc sums
                if stream == "dame" and typ == "fc" and time == "1200":
                    ref = (dt.datetime.strptime(day, "%Y%m%d")
                           - dt.timedelta(days=1)).strftime("%Y%m%d")
                    dsel = int(ref)
                else:
                    dsel = None

                def want(g, param=param, lvset=lvset, dsel=dsel):
                    if str(codes_get(g, "paramId")) != param:
                        return False
                    if lvset is not None and codes_get(g, "level") not in lvset:
                        return False
                    if dsel is not None and codes_get(g, "dataDate") != dsel:
                        return False
                    return True
                got = select(f, want, fo)
                exp = len(lvset) if lvset else 1
                if got == 0:            # e.g. a day whose source data was missing
                    other = ids_in(f) - {param}
                    why = (f"{f.name} encodes paramId {'/'.join(sorted(other))}, "
                           f"not {param}: NOT archived, check eccodes version"
                           if other and param not in ids_in(f)
                           else f"not computed for {day}")
                    unavailable.append(({"stream": stream, "type": typ,
                                         "levtype": lev, "param": param}, why))
                    continue
                if got != exp:
                    raise SystemExit(f"{f.name}: expected {exp} field(s) for "
                                     f"{param} {day}, found {got}")
                n += got
                params_in.append(param)
                if levels:
                    levels_in.update(levels)
        if n == 0:
            src.unlink(missing_ok=True)
            continue
        src.chmod(0o640)
        reqs.append({"stream": stream, "type": typ, "levtype": lev, "date": d,
                     "time": time, "step": step, "params": sorted(set(params_in), key=int),
                     "levels": sorted(levels_in, key=int), "source": src, "expect": n})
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
        "#SBATCH --time=04:00:00",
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
    a = ap.parse_args()

    tmpls = sorted(a.templates.glob("mars_request_*"))
    results = [find_gaps.check_template(t, a.period, a.origin) for t in tmpls]
    items = find_gaps.summarise(results)
    work = a.workdir.resolve()
    reqs, unavailable = plan(items, a.period, a.origin, work / "means",
                             work / "archive_src")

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
