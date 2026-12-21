#!/usr/bin/env bash
# fill_period.sh - fill the CARRA1 means for ONE period, end to end.
#
#   fill_period.sh PERIOD ORIGIN [--from STAGE] [--to STAGE]
#
#   PERIOD   YYYYMM  (e.g. 199501)
#   ORIGIN   no-ar-cw | no-ar-ce
#   --from   start at this stage (default: the period's recorded stage, or 'gen')
#   --to     stop after this stage (default: 'archive')
#
# Stages (in order):
#   gen       generate stage/retrieve/cost scripts + manifest (with drift guard)
#   guard     assert no wind direction in the retrieves
#   cost      list,output=cost precheck (validates requests + tape counts)
#   fetch     stage -> retrieve (paired, SLURM dependency), wait, verify counts
#   means     compute AN daily/monthly means, then stamp template-8 headers
#   fcmeans   compute the 27 FC monthly means (23 accumulated + 4 instantaneous)
#   archive   GENERATE the nhx archive script (nhx submits it; see below)
#
# Privilege separation: this driver runs as YOU and does gen..means. The archive
# stage only GENERATES archive_<period>_as_nhx.sh -- it does not archive. nhx (the
# only account with marser write rights) submits that script. So no stage here
# needs elevated rights, and "who archived" is always nhx.
#
# Design: each stage is a function that fails loudly and records progress to a
# shared ledger, so work is resumable and safe for several people at once.

set -uo pipefail

# --------------------------------------------------------------------------
# Config (override via config/fill.conf or environment)
# --------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/.." && pwd)"
CONF="${FILL_CONF:-$REPO_ROOT/config/fill.conf}"
[ -f "$CONF" ] && . "$CONF"

: "${FILLROOT:=${SCRATCH:-/tmp}/mars-pull/carra1}"   # per-period work dirs
: "${CONFIG_YML:=$REPO_ROOT/mars_scr/arxiv_fields.yml}"
: "${PRODUCTS:=$REPO_ROOT/config/moda_products_carra1.tsv}"  # product matrix
: "${GEN:=$REPO_ROOT/mars_scr/gen_mars_fetch.py}"
: "${GUARD:=$REPO_ROOT/tools/assert_no_winddir.sh}"
: "${MEANS:=$REPO_ROOT/means_scr/calc_means_clean.py}"
: "${STAMP:=$REPO_ROOT/means_scr/stamp_monthly_mean_an.py}"
: "${MEANS_SBATCH:=$REPO_ROOT/bin/means_calc.sbatch}"   # compute+stamp batch job
: "${FC_SBATCH:=$REPO_ROOT/bin/fc_means.sbatch}"         # FC accumulated+instantaneous job
: "${GENARCH:=$REPO_ROOT/mars_scr/gen_archive.py}"       # missing-only archive script
: "${TEMPLATES:=$REPO_ROOT/missing_data/mars_templates_carra1}"  # completeness templates
: "${GMBIN:=$REPO_ROOT/src/grib_mean.x}"
: "${LEVTYPES:=sfc,sol,pl,ml,hl}"
: "${LEDGER:=$FILLROOT/ledger.csv}"             # shared multi-person state

STAGES=(gen guard cost fetch means fcmeans archive)

# --------------------------------------------------------------------------
# Args
# --------------------------------------------------------------------------
PERIOD=""; ORIGIN=""; FROM=""; TO="archive"
while [ $# -gt 0 ]; do
  case "$1" in
    --from) FROM="$2"; shift 2;;
    --to)   TO="$2"; shift 2;;
    *) if [ -z "$PERIOD" ]; then PERIOD="$1"; elif [ -z "$ORIGIN" ]; then ORIGIN="$1"; fi; shift;;
  esac
done
[[ "$PERIOD" =~ ^[0-9]{6}$ ]] || { echo "usage: $0 PERIOD(YYYYMM) ORIGIN [--from S] [--to S]" >&2; exit 2; }
[ -n "$ORIGIN" ] || { echo "ORIGIN required (no-ar-cw | no-ar-ce)" >&2; exit 2; }

WORK="$FILLROOT/$ORIGIN/$PERIOD"
LOG="$WORK/fill.log"
mkdir -p "$WORK"

# --------------------------------------------------------------------------
# Group-readable work: fetch output lives in the owner's $SCRATCH, but nhx
# (for archiving) and other group members (for resume) must read it. All the
# fill users and nhx share groups (dk/hirlam/accord/cxrrea) and scratch is
# group-traversable, so group-read is enough -- no hpcperm copy, no world
# exposure. This makes files g+r regardless of the owner's umask.
# --------------------------------------------------------------------------
ensure_group_readable() { chmod -R g+rX "$WORK" 2>/dev/null || true; }

# --------------------------------------------------------------------------
# Ledger: one row per (period,origin). Columns:
#   period,origin,status,stage,owner,workdir,updated
# status: running | done | failed ; stage: last stage attempted.
# --------------------------------------------------------------------------
_ledger_init() { [ -f "$LEDGER" ] || echo "period,origin,status,stage,owner,workdir,updated" > "$LEDGER"; }
_ledger_set() {  # status stage
  _ledger_init
  local status="$1" stage="$2" now; now="$(date -Is)"
  local tmp; tmp="$(mktemp)"
  grep -v "^$PERIOD,$ORIGIN," "$LEDGER" > "$tmp" 2>/dev/null || true
  echo "$PERIOD,$ORIGIN,$status,$stage,$USER,$WORK,$now" >> "$tmp"
  mv "$tmp" "$LEDGER"
  chmod g+rw "$LEDGER" 2>/dev/null || true
}
_claim() {
  _ledger_init
  local row; row="$(grep "^$PERIOD,$ORIGIN," "$LEDGER" 2>/dev/null || true)"
  if [ -n "$row" ]; then
    local st ow; st="$(echo "$row" | cut -d, -f3)"; ow="$(echo "$row" | cut -d, -f5)"
    if [ "$st" = "running" ] && [ "$ow" != "$USER" ]; then
      echo "REFUSE: $PERIOD/$ORIGIN is 'running' under $ow (per ledger). " \
           "Coordinate or clear the row before retrying." >&2
      exit 1
    fi
  fi
}

log() { echo "[$(date -Is)] $*" | tee -a "$LOG" >&2; }
die() { log "FAILED at stage '$1': $2"; _ledger_set failed "$1"; exit 1; }

# --------------------------------------------------------------------------
# Stages
# --------------------------------------------------------------------------
stage_gen() {
  log "gen: generating fetch scripts for $PERIOD $ORIGIN (with drift guard)"
  python3 "$GEN" --period "$PERIOD" --origin "$ORIGIN" \
      --config "$CONFIG_YML" --products "$PRODUCTS" --outdir "$WORK" --cost \
      >>"$LOG" 2>&1 || die gen "gen_mars_fetch.py failed (drift guard or write)"
  ensure_group_readable
}

stage_guard() {
  log "guard: checking no wind direction in retrieves"
  bash "$GUARD" "$WORK"/retrieve1.sh "$WORK"/retrieve2.sh "$WORK"/retrieve3.sh \
      >>"$LOG" 2>&1 || die guard "wind direction present in a retrieve"
}

stage_cost() {
  log "cost: list,output=cost precheck (no tape)"
  for g in 1 2 3; do
    bash "$WORK/cost${g}.sh" >>"$LOG" 2>&1 || die cost "cost${g}.sh failed"
  done
}

stage_fetch() {
  log "fetch: paired stage->retrieve via SLURM dependency"
  ( cd "$WORK" || die fetch "cannot cd $WORK"
    jids=()
    for g in 1 2 3; do
      sj=$(sbatch --parsable "stage${g}.sh") || die fetch "sbatch stage${g} failed"
      rj=$(sbatch --parsable --dependency=afterok:"$sj" "retrieve${g}.sh") \
          || die fetch "sbatch retrieve${g} failed"
      jids+=("$rj")
      log "  group $g: stage $sj -> retrieve $rj"
    done
    log "  waiting for retrieves: ${jids[*]}"
    while squeue -h -j "$(IFS=,; echo "${jids[*]}")" 2>/dev/null | grep -q .; do
      sleep 60
    done
  ) || die fetch "fetch subshell failed"

  log "fetch: verifying retrieved field counts against manifest"
  verify_fetch || die fetch "retrieved counts do not match manifest (see log)"
  ensure_group_readable
  log "fetch: OK"
}

verify_fetch() {
  # Count the fields actually in each retrieve target (grib_count) and compare
  # with the manifest, block by block. Logs are not used: old runs leave
  # mars_ret_*.out files behind and the retrieve log has no stable count line.
  python3 - "$WORK" >>"$LOG" 2>&1 <<'PY'
import subprocess, sys, yaml
from pathlib import Path
w = Path(sys.argv[1])
m = yaml.safe_load((w / "expect_manifest.yml").read_text())
bad = 0
tot_got = tot_exp = 0
for name, b in sorted(m["blocks"].items()):
    f = w / b["target"]
    got = 0
    if f.exists() and f.stat().st_size:
        r = subprocess.run(["grib_count", str(f)], capture_output=True, text=True)
        got = int(r.stdout.split()[0]) if r.returncode == 0 and r.stdout.strip() else -1
    exp = int(b["expect"])
    flag = "OK" if got == exp else ("MISSING FILE" if got == 0 else "MISMATCH")
    bad |= got != exp
    tot_got += max(got, 0); tot_exp += exp
    print(f"  {name:14s} {b['target']:24s} got {got:7d}  expect {exp:7d}  {flag}")
print(f"  retrieved total={tot_got}  manifest expect={tot_exp}")
sys.exit(1 if bad else 0)
PY
}

# --- means: compute AN monthly means, then stamp template-8 headers --------
# AN-only (the non-accumulated products). The accumulated/FC products (precip,
# fluxes, min/max) are a separate stage still to be built; this stage produces
# and stamps the analysis monthly means, which validate byte-for-byte against
# the archive (values + header).
#
# Runs as a SLURM job (means_calc.sbatch does compute + stamp) rather than inline
# on the login node: the upper-air levels read hundreds of GB, which must not run
# on the login node and must survive logout. The driver submits and waits on it,
# exactly like stage_fetch. The one batch script is the single compute+stamp path
# (sbatch-by-hand and driver use it identically).
stage_means() {
  log "means: computing + stamping AN monthly means via SLURM (levtypes=$LEVTYPES)"
  [ -x "$GMBIN" ] || die means "grib_mean.x missing/zero: $GMBIN (build: cd src && ./compile_aa.sh)"
  [ -f "$PRODUCTS" ] || die means "product matrix missing: $PRODUCTS"
  [ -f "$MEANS_SBATCH" ] || die means "means batch script missing: $MEANS_SBATCH"

  ( cd "$WORK" || die means "cannot cd $WORK"
    # pass PERIOD/ORIGIN/LEVTYPES as args; REPO auto-derives in the job, and
    # FILLROOT/PRODUCTS are exported so the job uses this driver's paths.
    jid=$(FILLROOT="$FILLROOT" PRODUCTS="$PRODUCTS" \
          sbatch --parsable --export=ALL,FILLROOT="$FILLROOT",PRODUCTS="$PRODUCTS" \
                 "$MEANS_SBATCH" "$PERIOD" "$ORIGIN" "$LEVTYPES") \
        || die means "sbatch means_calc failed"
    log "  means job $jid submitted; waiting"
    while squeue -h -j "$jid" 2>/dev/null | grep -q .; do sleep 60; done
    # job state after it leaves the queue
    local st
    st=$(sacct -n -j "$jid" -o State 2>/dev/null | head -1 | tr -d ' ')
    log "  means job $jid final state: ${st:-unknown}"
    case "$st" in COMPLETED) : ;; *) die means "means job $jid did not COMPLETE ($st); see means_calc.$jid.out";; esac
  ) || exit 1

  ensure_group_readable
  log "means: OK (AN monthly means computed + stamped in $WORK/means)"
}

# --- fcmeans: the 27 FC sfc monthly means, as a SLURM job --------------------
# 23 accumulated products (daily sums, monthly mean, 3-range template 8) and 4
# instantaneous products (T+3 daily means, monthly mean, single-range template 8),
# computed locally from FC_ACC_SFC_/FC_INSTA_SFC_<period>.grb, which the fetch
# stage retrieves right after staging the surface group. No MARS requests here.
# Output: mon_mean.fc.* in $WORK/means.
stage_fcmeans() {
  log "fcmeans: computing FC monthly means via SLURM"
  [ -x "$GMBIN" ] || die fcmeans "grib_mean.x missing: $GMBIN"
  [ -f "$FC_SBATCH" ] || die fcmeans "fc batch script missing: $FC_SBATCH"
  ( cd "$WORK" || die fcmeans "cannot cd $WORK"
    jid=$(sbatch --parsable --export=ALL,FILLROOT="$FILLROOT" \
                 "$FC_SBATCH" "$PERIOD" "$ORIGIN") \
        || die fcmeans "sbatch fc_means failed"
    log "  fc means job $jid submitted; waiting"
    while squeue -h -j "$jid" 2>/dev/null | grep -q .; do sleep 60; done
    local st
    st=$(sacct -n -j "$jid" -o State 2>/dev/null | head -1 | tr -d ' ')
    log "  fc means job $jid final state: ${st:-unknown}"
    case "$st" in COMPLETED) : ;; *) die fcmeans "fc means job $jid did not COMPLETE ($st); see fc_means.$jid.out";; esac
  ) || exit 1
  ensure_group_readable
  log "fcmeans: OK (FC monthly means in $WORK/means)"
}

# --- archive: GENERATE the nhx archive script (does not archive) --------
# gen_archive.py asks MARS what is missing now (completeness templates), copies
# exactly those fields from $WORK/means into $WORK/archive_src/, and writes
# $WORK/archive_<period>_<origin>_as_nhx.sh with production's request keys. The
# script re-checks MARS before every request and skips anything that exists.
stage_archive() {
  log "archive: generating nhx archive script for missing fields only"
  python3 "$GENARCH" --period "$PERIOD" --origin "$ORIGIN" --workdir "$WORK" \
      --templates "$TEMPLATES" >>"$LOG" 2>&1 \
      || die archive "gen_archive.py failed (see $LOG)"
  ensure_group_readable
  tail -8 "$LOG" | grep -E "archive requests|not scheduled" >&2 || true
  log "archive: NEXT STEP -- review, then nhx submits:  sbatch $WORK/archive_${PERIOD}_${ORIGIN}_as_nhx.sh"
}

# --------------------------------------------------------------------------
# Driver: run stages from FROM to TO
# --------------------------------------------------------------------------
_claim
_ledger_set running "${FROM:-gen}"

started=0
for s in "${STAGES[@]}"; do
  if [ -n "$FROM" ] && [ "$started" -eq 0 ]; then
    [ "$s" = "$FROM" ] && started=1 || continue
  fi
  _ledger_set running "$s"
  "stage_$s"
  if [ "$s" = "$TO" ]; then
    log "reached --to '$TO'; stopping"
    _ledger_set done "$s"
    exit 0
  fi
done
_ledger_set done "${STAGES[-1]}"