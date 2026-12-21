#!/usr/bin/env python3
"""Generate MARS stage + retrieve scripts for one CARRA period, tape-optimised.

Builds, from arxiv_fields.yml, the 3 stage + 3 retrieve requests recommended by
the ECMWF MARS team (Roberto Cuccu): merge requests that share tapes, and
retrieve each group immediately after staging it.

  Stage 1 / Retrieve 1 : LEVTYPE = HL/PL/ML , TYPE = AN + FC
  Stage 2 / Retrieve 2 : LEVTYPE = SFC       , TYPE = AN + FC
  Stage 3 / Retrieve 3 : LEVTYPE = SOL       , TYPE = AN + FC

Design points (see the plan doc):
  * Stage BROAD  (PARAM=ALL, LEVELIST=ALL, STEP=ALL, TIME=ALL) - one tape, fast.
  * Retrieve NARROW to the real params/levels/steps from the config.
  * AN and FC are staged together but RETRIEVED separately (different steps).
  * FC steps differ by analysis time: 00/12 run long (steps 1..30), the other
    six times run short (1/2/3; ml is 1/2 always). So FC retrieves split into a
    LONG-times block and a SHORT-times block, keeping EXPECT an exact product.
  * Wind direction (260260 sfc, 3031 hl) is STRIPPED from retrieves (excluded
    from the backfill). It is fine to leave in the broad stage.
  * NO EXPECT on the fill retrieves: a fill, by definition, pulls whatever is
    present (the holes are what we are repairing), so a strict EXPECT would fail
    on exactly the periods we want to fix. Instead the expected counts are
    written to a sidecar manifest (expect_manifest.yml) for the ARCHIVE step to
    verify the final archived set against. EXPECT belongs on archive, not fill.

Usage:
  python gen_mars_fetch.py --period 199407 --origin no-ar-cw \
      --config mars_scr/arxiv_fields.yml --outdir ./fetch_199407

Produces in --outdir:  stage1.sh stage2.sh stage3.sh
                       retrieve1.sh retrieve2.sh retrieve3.sh
Each retrieve names per-block TARGET files AN/FC_<LEV>_<PERIOD>.grb[.long/.short].
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
from pathlib import Path

import yaml

# Wind direction is excluded from the fill. Stripped from RETRIEVE param lists.
WIND_DIR = {"260260", "3031"}

# Source-only static fields: fetched (some are inputs to other products) but not
# archived as monthly means, so they are legitimately in the config but absent
# from the product matrix. Not a drift error.
STATIC_SOURCE = {"172", "173", "228002"}

# Renamed-from-source products: archived under a paramId differing from their
# OPER source id (235244<-173, 263006<-260649); deferred until the sourcing is
# confirmed (see moda_products_carra1.NOTES.md). In the matrix but not yet in the
# fetch list -- expected, not a drift error.
RENAMED_SOURCE = {"235244", "263006"}

# Inputs for the 27 FC sfc monthly-mean products, computed locally by
# means_scr/calc_fc_means.py from the two files retrieved in group 2:
#   accumulated  : daily sum from the 00/12 UTC runs, steps 6/12/18
#   instantaneous: daily mean of the T+3 forecasts from all 8 runs
# Both need the day BEFORE the month (12 UTC run / 21 UTC run respectively).
# Keep in sync with calc_accum_means.ACCUM_PARAMS / calc_fc_insta_means.INSTA_PARAMS;
# the --products drift guard checks the union against the archive.
FC_ACC_PARAMS = ["228228", "235015", "260645", "174008", "260430", "260259",
                 "235072", "146", "147", "235019", "235071", "47", "260264",
                 "176", "169", "210", "177", "175", "211", "178", "179",
                 "235017", "235018"]
FC_INSTA_PARAMS = ["78", "79", "260648", "260509"]

# Forecast time groups (CARRA long- vs short-forecast analyses).
FC_LONG_TIMES = ["0000", "1200"]
FC_SHORT_TIMES = ["0300", "0600", "0900", "1500", "1800", "2100"]
ALL_TIMES = ["0000", "0300", "0600", "0900", "1200", "1500", "1800", "2100"]

# The three tape-co-located groups: (group id, [levtypes])
GROUPS = [
    (1, ["hl", "pl", "ml"]),
    (2, ["sfc"]),
    (3, ["sol"]),
]

SBATCH = (
    "#!/usr/bin/env bash\n"
    "#SBATCH --job-name={job}\n"
    "#SBATCH --time={time}\n"
    "#SBATCH --output={job}.%j.out\n"
    "#SBATCH --error={job}.%j.err\n\n"
)


FIRST_DATE = "19900901"   # first day of the CARRA1 record: nothing exists before it


def day_before(d: str) -> str:
    """The day before d, but never before the start of the record: for the
    first month (199009) the FC inputs start on its first day, and day 1's
    daily FC products cannot be computed."""
    prev = (dt.datetime.strptime(d, "%Y%m%d") - dt.timedelta(days=1)).strftime("%Y%m%d")
    return max(prev, FIRST_DATE)


def n_dates(d1: str, d2: str) -> int:
    f = "%Y%m%d"
    return (dt.datetime.strptime(d2, f) - dt.datetime.strptime(d1, f)).days + 1


def period_dates(period: str) -> tuple[str, str]:
    y, m = int(period[:4]), int(period[4:6])
    last = calendar.monthrange(y, m)[1]
    return f"{y:04d}{m:02d}01", f"{y:04d}{m:02d}{last:02d}"


def _split(v) -> list[str]:
    return [p.strip() for p in str(v).split("/") if str(p).strip()]


def strip_wdir(params: list[str]) -> list[str]:
    return [p for p in params if p not in WIND_DIR]


def load_products(path: Path) -> dict:
    """Read the product matrix TSV (levtype, type, param) -> {(lev,typ): set}."""
    prods: dict = {}
    with path.open() as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) != 3 or parts[0] == "levtype":
                continue
            lev, typ, param = parts
            prods.setdefault((lev, typ), set()).add(param)
    return prods


def check_against_products(cyc: dict, products: dict) -> None:
    """Fail loudly if the config's an fetch lists have drifted from the archive's
    an product set. This is the guard against the 'two config sources drift
    apart' bug: the fetch must cover every archived an product (bar the deferred
    renamed ones), and must not claim to produce products the archive doesn't
    store (bar source-only statics and wind direction).

    Only an is checked: fc products are accumulated and handled by a separate
    stage with its own sourcing, so the fc fetch list is intentionally broader
    than the fc an-mean product set.
    """
    problems = []
    for lev in cyc.get("an", {}):
        archived = products.get((lev, "an"))
        if archived is None:
            continue  # no archived an products at this level (nothing to check)
        fetch = set(_split(cyc["an"][lev]["param"]))
        # products the fetch should yield after meaning (drop source-only noise)
        effective = fetch - STATIC_SOURCE - WIND_DIR
        expected = archived - RENAMED_SOURCE - WIND_DIR
        missing = expected - effective          # archived product not fetched
        extra = effective - expected            # fetched "product" not archived
        if missing:
            problems.append(f"  an/{lev}: MISSING archived products in fetch: "
                            f"{'/'.join(sorted(missing))}")
        if extra:
            problems.append(f"  an/{lev}: fetch has non-products (not in archive): "
                            f"{'/'.join(sorted(extra))}")
    fc_arch = products.get(("sfc", "fc"), set())
    fc_fetch = set(FC_ACC_PARAMS) | set(FC_INSTA_PARAMS)
    if fc_arch and fc_fetch != fc_arch:
        problems.append(f"  fc/sfc: inputs {'/'.join(sorted(fc_fetch ^ fc_arch))} "
                        f"differ from the archived fc product set")
    if problems:
        raise SystemExit(
            "arxiv_fields.yml an lists have drifted from the product matrix:\n"
            + "\n".join(problems)
            + "\n(fix the config, or update the matrix + NOTES if the archive "
              "set really changed. Statics, wind-dir and the deferred renamed "
              "products 235244/263006 are already accounted for.)")


def load_cycle(cfg_path: Path, cycle_time: str = "cy00") -> dict:
    """Return one cycle's config. AN is identical across cycles; FC steps vary,
    but we take step lists from the explicit FC_* time groups below, so any
    cycle's param/levelist is fine. We read cy00 for params+levels and cy00/cy12
    are the long cycles for the step pattern (handled via FC_* constants)."""
    with cfg_path.open() as fh:
        d = yaml.safe_load(fh)
    if cycle_time not in d:
        raise SystemExit(f"cycle {cycle_time} not in {cfg_path}")
    return d[cycle_time]


# ---------------------------------------------------------------------------
# Stage scripts (broad)
# ---------------------------------------------------------------------------

def stage_script(gid: int, levtypes: list[str], d1: str, d2: str,
                 origin: str, types: str = "AN/FC") -> str:
    job = f"mars_stage_{gid}"
    body = SBATCH.format(job=job, time="12:00:00") + "mars << EOF\n"
    # SOL has a small fixed levelist; keep LEVELIST=ALL for others.
    levelist = "2/1" if levtypes == ["sol"] else "ALL"
    body += (
        "\nSTAGE,\n"
        f"    DATE       = {d1}/TO/{d2},\n"
        "    TIME       = ALL,\n"
        f"    ORIGIN     = {origin.upper()},\n"
        "    STEP       = ALL,\n"
        f"    LEVELIST   = {levelist},\n"
        "    PARAM      = ALL,\n"
        "    EXPVER     = prod,\n"
        "    CLASS      = RR,\n"
        f"    LEVTYPE    = {'/'.join(lt.upper() for lt in levtypes)},\n"
        f"    TYPE       = {types},\n"
        "    STREAM     = OPER\n"
        "EOF\n"
    )
    return body


# ---------------------------------------------------------------------------
# Retrieve scripts (narrow, with EXPECT, wind-dir stripped, FC long/short split)
# ---------------------------------------------------------------------------

def _retrieve_block(*, d1, d2, origin, times, step, levelist, params,
                    levtype, typ, target, cost=False,
                    first_date=None) -> tuple[str, dict]:
    """One retrieve block. Returns (text, detail) where detail carries the
    expected field count and the keys the archive step needs to verify it.

    cost=True produces a `list, output=cost` block instead (no TARGET, no
    trailing comma) for a cheap metadata/tape precheck. Each such block must be
    its own standalone MARS request (one `mars` call per block), since multiple
    `list` verbs cannot be stacked in a single invocation.
    """
    if first_date:                # block starts before the month (FC inputs)
        d1 = first_date
    n_params = len(params)
    n_levels = len(_split(levelist))
    n_steps = len(_split(step)) if step else 1
    n_times = len(times)
    n_days = n_dates(d1, d2)      # MARS counts every date separately
    expect = n_params * n_levels * n_steps * n_times * n_days
    detail = {
        "target": target,
        "levtype": levtype,
        "type": typ,
        "expect": expect,
        "n_params": n_params,
        "n_levels": n_levels,
        "n_steps": n_steps,
        "n_times": n_times,
        "n_days": n_days,
        "dates": f"{d1}/TO/{d2}",
        "step": step or "0",
        "times": "/".join(times),
        "params": "/".join(params),
    }

    verb = "list, output=cost," if cost else "retrieve,"
    lines = [f"\n{verb}",
             f"    DATE       = {d1}/TO/{d2},",
             f"    TIME       = {'/'.join(times)},",
             f"    ORIGIN     = {origin.upper()},"]
    if step:
        lines.append(f"    STEP       = {step},")
    lines.append(f"    LEVELIST   = {levelist},")
    lines.append(f"    PARAM      = {'/'.join(params)},")
    # NOTE: no EXPECT on the fill retrieve. A fill takes whatever exists
    # (partial is expected). The expect count is returned for the manifest.
    tail = ["    EXPVER     = prod,",
            "    CLASS      = RR,",
            f"    LEVTYPE    = {levtype.upper()},",
            f"    TYPE       = {typ.upper()},"]
    if cost:
        # last keyword: NO trailing comma, NO target (list writes nothing).
        tail.append("    STREAM     = OPER")
    else:
        tail.append("    STREAM     = OPER,")
        tail.append(f"    TARGET  =  {target}")
    lines += tail
    return "\n".join(lines) + "\n", detail


def _block_specs(levtypes, cyc, period):
    """Yield (key, kwargs) for each retrieve block of these level types.
    kwargs are the per-block arguments to _retrieve_block (minus d1/d2/origin/
    cost). One place defines the blocks so retrieve, cost and manifest agree.

    AN: one block per level type (the AN monthly means).
    FC: only the inputs of the 27 FC sfc products. No FC products exist for
    sol/pl/ml/hl, so no FC is retrieved there (it was several hundred GB/month
    nothing used). Both FC blocks start the day before the month.
    """
    d0 = day_before(period_dates(period)[0])
    for lev in levtypes:
        an = cyc["an"][lev]
        an_params = strip_wdir(_split(an["param"]))
        an_lev = str(an.get("levelist", "9999"))
        yield f"an_{lev}", dict(
            times=ALL_TIMES, step=None, levelist=an_lev, params=an_params,
            levtype=lev, typ="an", target=f"AN_{lev.upper()}_{period}.grb")
        if lev != "sfc":
            continue
        yield "fc_sfc_acc", dict(
            times=["0000", "1200"], step="6/12/18", levelist="9999",
            params=FC_ACC_PARAMS, levtype="sfc", typ="fc", first_date=d0,
            target=f"FC_ACC_SFC_{period}.grb")
        yield "fc_sfc_insta", dict(
            times=ALL_TIMES, step="3", levelist="9999",
            params=FC_INSTA_PARAMS, levtype="sfc", typ="fc", first_date=d0,
            target=f"FC_INSTA_SFC_{period}.grb")


# Retrieve only these block keys (e.g. fc_sfc_acc,fc_sfc_insta); None = all.
ONLY_BLOCKS: set[str] | None = None


def _selected(specs):
    for key, kw in specs:
        if ONLY_BLOCKS is None or key in ONLY_BLOCKS:
            yield key, kw


RETRIEVE_HELPER = r'''
# Each block is its own MARS call. MARS fails a retrieve that finds fewer fields
# than requested ("Expected N, got M"), and would then skip the blocks after it.
# Source fields missing in MARS are a fact of the record, not an error here: a
# block that got SOME fields is recorded as PARTIAL and the job goes on; the
# verify job counts the fields and the 8-analyses / 27-day rules handle gaps.
# Any other MARS error, or no fields at all, fails the job.
partial=0; fail=0
ret() {  # ret NAME  (request on stdin)
  local log; log=$(mktemp)
  mars 2>&1 | tee "$log"; local rc=${PIPESTATUS[0]}
  if [ "$rc" -ne 0 ]; then
    local all ok
    all=$(grep -c 'ERROR' "$log")
    ok=$(grep -cE 'ERROR.*(Last error is -43|Expected [0-9]+, got [0-9]+|Request failed|Some errors reported)' "$log")
    if grep -qE 'Expected [0-9]+, got [1-9]' "$log" && [ "$all" -eq "$ok" ]; then
      echo "RETRIEVE PARTIAL $1: $(grep -oE 'Expected [0-9]+, got [0-9]+' "$log" | tail -1)"
      partial=1
    else
      echo "RETRIEVE FAILED $1 (rc=$rc)"; fail=1
    fi
  else
    echo "RETRIEVE OK $1"
  fi
  rm -f "$log"
}
'''


def retrieve_script(gid, levtypes, cyc, d1, d2, origin, period):
    """One retrieve .sh: one MARS call per block (see RETRIEVE_HELPER)."""
    body = (SBATCH.format(job=f"mars_ret_{gid}", time="08:00:00")
            + "set -uo pipefail\n" + RETRIEVE_HELPER)
    expects: dict[str, dict] = {}
    for key, kw in _selected(_block_specs(levtypes, cyc, period)):
        txt, exp = _retrieve_block(d1=d1, d2=d2, origin=origin, **kw)
        body += f"\nret {key} << EOF{txt}EOF\n"
        expects[key] = exp
    body += '\n[ "$fail" -eq 0 ] || exit 1\nexit 0\n'
    return body, expects


def cost_script(gid, levtypes, cyc, d1, d2, origin, period):
    """One cost-precheck .sh: each block is its OWN `mars` call (list verbs
    cannot be stacked), so tape/field counts come back per block cleanly."""
    out = [SBATCH.format(job=f"mars_cost_{gid}", time="01:00:00").rstrip() + "\n"]
    for key, kw in _selected(_block_specs(levtypes, cyc, period)):
        txt, _ = _retrieve_block(d1=d1, d2=d2, origin=origin, cost=True, **kw)
        out.append(f'echo "===== {key} ====="')
        out.append("mars << EOF" + txt + "EOF\n")
    return "\n".join(out)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--period", required=True, help="YYYYMM")
    ap.add_argument("--origin", required=True, help="e.g. no-ar-cw / no-ar-ce")
    ap.add_argument("--config", type=Path,
                    default=Path("mars_scr/arxiv_fields.yml"))
    ap.add_argument("--cycle", default="cy00",
                    help="which cycle's param/level lists to read (default cy00; "
                         "they are identical for params/levels)")
    ap.add_argument("--outdir", type=Path, default=Path("."))
    ap.add_argument("--products", type=Path, default=None,
                    help="product matrix TSV (levtype<TAB>type<TAB>param). If "
                         "given, assert the config's an fetch lists match the "
                         "archived an product set (drift guard). Strongly "
                         "recommended.")
    ap.add_argument("--only-blocks", default=None,
                    help="comma list of retrieve blocks to keep, e.g. "
                         "an_sfc,fc_sfc_acc,fc_sfc_insta. Groups without a kept "
                         "block get no scripts; a group's stage covers only the "
                         "level types and types (AN/FC) of its kept blocks, but "
                         "stays broad in dates, params and levels")
    ap.add_argument("--cost", action="store_true",
                    help="also write cost1-3.sh: cheap `list, output=cost` "
                         "prechecks (no tape, no data) to validate requests and "
                         "tape counts before staging. Run them with bash.")
    args = ap.parse_args()

    if len(args.period) != 6 or not args.period.isdigit():
        raise SystemExit("--period must be YYYYMM")

    cyc = load_cycle(args.config, args.cycle)
    global ONLY_BLOCKS
    if args.only_blocks:
        ONLY_BLOCKS = {b.strip() for b in args.only_blocks.split(",") if b.strip()}

    if args.products is not None:
        if not args.products.exists():
            raise SystemExit(f"product matrix not found: {args.products}")
        check_against_products(cyc, load_products(args.products))
        print(f"drift guard: config an lists match {args.products} OK")
    else:
        print("WARN: no --products given; skipping the config/matrix drift guard")

    d1, d2 = period_dates(args.period)
    args.outdir.mkdir(parents=True, exist_ok=True)

    all_expects = {}
    for gid, levtypes in GROUPS:
        types = "AN/FC"
        if ONLY_BLOCKS is not None:
            keys = [k for k, _ in _selected(_block_specs(levtypes, cyc, args.period))]
            for f in ("stage", "retrieve", "cost"):       # no stale scripts of a skipped group
                (args.outdir / f"{f}{gid}.sh").unlink(missing_ok=True)
            if not keys:
                continue
            an_levs = [k[3:] for k in keys if k.startswith("an_")]
            has_fc = any(k.startswith("fc_") for k in keys)
            levtypes_stage = [lt for lt in levtypes if lt in an_levs or (has_fc and lt == "sfc")]
            types = "/".join(t_ for t_, on in (("AN", bool(an_levs)), ("FC", has_fc)) if on)
        else:
            levtypes_stage = levtypes
            has_fc = "sfc" in levtypes
        # FC inputs need the day before the month
        sd1 = day_before(d1) if has_fc else d1
        st = stage_script(gid, levtypes_stage, sd1, d2, args.origin, types)
        (args.outdir / f"stage{gid}.sh").write_text(st)
        rt, exps = retrieve_script(gid, levtypes, cyc, d1, d2,
                                   args.origin, args.period)
        (args.outdir / f"retrieve{gid}.sh").write_text(rt)
        all_expects.update(exps)
        if args.cost:
            ct = cost_script(gid, levtypes, cyc, d1, d2,
                             args.origin, args.period)
            (args.outdir / f"cost{gid}.sh").write_text(ct)

    # Sidecar manifest: the expected field counts the ARCHIVE step verifies
    # against. The fill retrieves carry NO expect (partial is fine); the archive
    # uses this to confirm the final archived set is complete.
    manifest = {
        "period": args.period,
        "origin": args.origin,
        "dates": f"{d1}/TO/{d2}",
        "note": ("expected counts for the ARCHIVE step. Fill retrieves take "
                 "whatever exists; completeness is verified at archive time. "
                 "Wind direction (260260/3031) is excluded."),
        "blocks": all_expects,
        "total_expect": sum(v["expect"] for v in all_expects.values()),
    }
    manifest_path = args.outdir / "expect_manifest.yml"
    with manifest_path.open("w") as fh:
        yaml.safe_dump(manifest, fh, sort_keys=True, default_flow_style=False)

    extra = " cost1-3.sh," if args.cost else ""
    print(f"wrote stage1-3.sh, retrieve1-3.sh,{extra} and expect_manifest.yml "
          f"to {args.outdir}/")
    if args.cost:
        print("  precheck: bash cost1.sh   (cheap, no tape; validates + tape count)")
    print(f"period {args.period}  origin {args.origin}  dates {d1}/TO/{d2}")
    print("fill retrieves carry NO expect; expected counts (for archive):")
    for k in sorted(all_expects):
        print(f"  {k:18s} {all_expects[k]['expect']}")
    print(f"  {'TOTAL':18s} {manifest['total_expect']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
