#!/usr/bin/env bash
# run_surface_fc.sh WORKLIST [--lanes N] [--limit M] [--retry-failed] [--dry-run]
#
# Submits the surface-FC run for the months in WORKLIST (lines "origin period
# [fields]", from worklist.py): per month
#   gen (FC input blocks only) -> stage2 -> retrieve2 -> fc_month.sbatch
# as SLURM jobs. N lanes run in parallel; within a lane each month waits for the
# previous one to finish (in any state), so N bounds the load on MARS. A failed
# step cancels the rest of that month (--kill-on-invalid-dep) without blocking
# the lane. Months already submitted (runner.jobs present) are skipped.
# Lane tails are kept in $FILLROOT/runner.lanes, so a later invocation queues
# behind the jobs of the previous one instead of adding parallel load.
#
# Watch with runner_status.sh. nhx archives ready months with nhx_submit_ready.sh.

set -uo pipefail
WL="${1:?usage: run_surface_fc.sh WORKLIST [--lanes N] [--limit M] [--dry-run]}"; shift
LANES=2; LIMIT=20; DRY=0; RETRY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --lanes) LANES="$2"; shift 2;;
    --limit) LIMIT="$2"; shift 2;;
    --dry-run) DRY=1; shift;;
    --retry-failed) RETRY=1; shift;;
    *) echo "unknown option $1" >&2; exit 2;;
  esac
done
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; REPO="$(cd "$HERE/.." && pwd)"
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
GEN="$REPO/mars_scr/gen_mars_fetch.py"
CFG="${CFG:-$REPO/mars_scr/arxiv_fields.yml}"
PRODUCTS="${PRODUCTS-$REPO/config/moda_products_carra1.tsv}"   # drift guard; PRODUCTS= disables
SB="sbatch --parsable --kill-on-invalid-dep=yes"
LANEFILE="$FILLROOT/runner.lanes"
declare -a last
# continue behind jobs from an earlier invocation that are still queued/running
if [ -s "$LANEFILE" ] && [ "$DRY" -eq 0 ]; then
  i=0
  for j in $(cat "$LANEFILE"); do
    [ "$i" -lt "$LANES" ] || break
    if [ -n "$(squeue -h -j "$j" -o %i 2>/dev/null)" ]; then last[$i]=$j; fi
    i=$((i+1))
  done
fi
n=0
while read -r ORIGIN PERIOD _; do
  [ -n "${ORIGIN:-}" ] || continue
  W="$FILLROOT/$ORIGIN/$PERIOD"
  if [ -e "$W/runner.jobs" ]; then
    if [ "$RETRY" -eq 1 ] && grep -q '^failed' "$W/fc_month.status" 2>/dev/null; then
      [ "$DRY" -eq 1 ] || mv "$W/runner.jobs" "$W/runner.jobs.$(date +%s)"
      echo "retry $ORIGIN $PERIOD ($(cut -d' ' -f1-2 "$W/fc_month.status"))"
    else
      echo "skip $ORIGIN $PERIOD (already submitted)"; continue
    fi
  fi
  [ "$n" -lt "$LIMIT" ] || break
  lane=$(( n % LANES )); dep=""
  [ -n "${last[$lane]:-}" ] && dep="--dependency=afterany:${last[$lane]}"
  if [ "$DRY" -eq 1 ]; then
    echo "would submit $ORIGIN $PERIOD in lane $lane ${dep}"; last[$lane]="X$n"; n=$((n+1)); continue
  fi
  mkdir -p "$W"
  python3 "$GEN" --period "$PERIOD" --origin "$ORIGIN" --config "$CFG" ${PRODUCTS:+--products "$PRODUCTS"} \
      --outdir "$W" --only-blocks fc_sfc_acc,fc_sfc_insta > "$W/gen.log" 2>&1 \
      || { echo "gen FAILED for $ORIGIN $PERIOD (see $W/gen.log)"; continue; }
  # only group 2 (SFC) is used here: remove the HL/PL/ML and SOL scripts so
  # nobody submits them by accident
  rm -f "$W"/stage1.sh "$W"/stage3.sh "$W"/retrieve1.sh "$W"/retrieve3.sh
  sj=$(cd "$W" && $SB $dep stage2.sh) || { echo "sbatch stage FAILED $ORIGIN $PERIOD"; continue; }
  rj=$(cd "$W" && $SB --dependency=afterok:$sj retrieve2.sh) \
    || { scancel "$sj"; echo "sbatch retrieve FAILED $ORIGIN $PERIOD"; continue; }
  pj=$(cd "$W" && $SB --dependency=afterok:$rj --export=ALL,FILLROOT="$FILLROOT" \
          "$REPO/bin/fc_month.sbatch" "$PERIOD" "$ORIGIN") \
    || { scancel "$sj" "$rj"; echo "sbatch process FAILED $ORIGIN $PERIOD"; continue; }
  echo "$sj $rj $pj" > "$W/runner.jobs"
  echo "submitted $(date -Is)" > "$W/fc_month.status"
  chmod -R g+rX "$W" 2>/dev/null || true
  echo "$ORIGIN $PERIOD lane $lane: stage $sj -> retrieve $rj -> process $pj"
  last[$lane]=$pj; n=$((n+1))
  echo "${last[*]}" > "$LANEFILE"
done < "$WL"
echo "$n month(s) submitted in $LANES lane(s)"
