#!/usr/bin/env bash
#SBATCH --job-name=means_calc
#SBATCH --qos=nf                 # fractional node is plenty for the means step
#SBATCH --time=12:00:00
#SBATCH --mem=16G
#SBATCH --output=%x.%j.out       # <jobname>.<jobid>.out in the submit dir
#SBATCH --error=%x.%j.out
#
# means_calc.sbatch - run calc_means_clean.py as a batch job (survives logout).
#
#   sbatch bin/means_calc.sbatch PERIOD ORIGIN [LEVTYPES] [monthly-only]
#       PERIOD    YYYYMM           (e.g. 201807)
#       ORIGIN    no-ar-cw | no-ar-ce
#       LEVTYPES  comma list       (default: sfc,sol,pl,ml,hl)
#
# Paths come from the environment the same way the manual run does:
#   FILLROOT  (default $SCRATCH/mars-pull/carra1)  -> WORK = $FILLROOT/$ORIGIN/$PERIOD
#   REPO      repo checkout holding means_scr/, src/grib_mean.x, config/
#   PRODUCTS  product matrix TSV (default $REPO/config/moda_products_carra1.tsv)
# Override any before sbatch, or edit the defaults below.

set -uo pipefail

PERIOD="${1:?usage: sbatch means_calc.sbatch PERIOD ORIGIN [LEVTYPES]}"
ORIGIN="${2:?ORIGIN required (no-ar-cw | no-ar-ce)}"
LEVTYPES="${3:-sfc,sol,pl,ml,hl}"
MODE="${4:-}"          # "monthly-only": reuse the daily stacks already computed
MODEARG=""; [ "$MODE" = monthly-only ] && MODEARG="--monthly-only"

# REPO defaults to this script's own repo (bin/ -> repo root), so it works even
# though ECMWF's jobfilter sets SBATCH_EXPORT=NONE (your login-shell exports do
# NOT reach the job). Override by exporting REPO and adding it to --export, e.g.
#   sbatch --export=ALL,REPO=$REPO bin/means_calc.sbatch ...
if [ -z "${REPO:-}" ]; then
  _self="$(scontrol show job "$SLURM_JOB_ID" 2>/dev/null | sed -n 's/.*Command=\([^ ]*\).*/\1/p')"
  [ -n "$_self" ] || _self="${BASH_SOURCE[0]}"
  REPO="$(cd "$(dirname "$_self")/.." && pwd)"
fi
: "${FILLROOT:=${SCRATCH:?SCRATCH not set}/mars-pull/carra1}"

WORK="$FILLROOT/$ORIGIN/$PERIOD"
GMBIN="$REPO/src/grib_mean.x"
: "${PRODUCTS:=$REPO/config/moda_products_carra1.tsv}"

module load ecmwf-toolbox python3
rm -f "$WORK/means/.done_an_${LEVTYPES//,/_}"      # set again only on success

echo "[$(date -Is)] means_calc: period=$PERIOD origin=$ORIGIN levtypes=$LEVTYPES"
echo "  WORK=$WORK"
echo "  GMBIN=$GMBIN"
echo "  PRODUCTS=$PRODUCTS"
[ -x "$GMBIN" ] || { echo "ERROR: grib_mean.x not found/executable: $GMBIN" >&2; exit 2; }
[ -d "$WORK" ] || { echo "ERROR: work dir missing: $WORK" >&2; exit 2; }
[ -f "$PRODUCTS" ] || { echo "ERROR: product matrix missing: $PRODUCTS" >&2; exit 2; }

python3 -u "$REPO/means_scr/calc_means_clean.py" \
    --workdir "$WORK" --period "$PERIOD" --origin "$ORIGIN" \
    --gmbin "$GMBIN" --products "$PRODUCTS" --levtypes "$LEVTYPES" $MODEARG
rc=$?
[ "$rc" -eq 0 ] || { echo "[$(date -Is)] means_calc: compute failed rc=$rc"; exit $rc; }

# Stamp template-8 monthly-mean headers (AN). Same step the driver's stage_means
# runs, so the sbatch path and the driver path produce identical stamped output.
# --products makes it stamp only real products (skipping stale statics) and the
# stamp is idempotent (already-template-8 files count as done), so re-runs are
# safe.
echo "[$(date -Is)] means_calc: stamping template-8 headers (AN)"
python3 -u "$REPO/means_scr/stamp_monthly_mean_an.py" \
    --period "$PERIOD" --means-dir "$WORK/means" --in-place --products "$PRODUCTS" \
    --levtypes "$LEVTYPES"
rc=$?
[ "$rc" -eq 0 ] || { echo "[$(date -Is)] means_calc: monthly stamp failed rc=$rc"; exit $rc; }

# Daily AN means: stamp a template-8 copy (day_mean.an.*) of each daily stack;
# the stacks themselves stay as computed.
echo "[$(date -Is)] means_calc: stamping template-8 headers (AN daily)"
python3 -u "$REPO/means_scr/stamp_daily_mean_an.py" --period "$PERIOD" --means-dir "$WORK/means" \
    --levtypes "$LEVTYPES"
rc=$?
# success marker for the month's finish job (run_months.sh)
[ "$rc" -eq 0 ] && touch "$WORK/means/.done_an_${LEVTYPES//,/_}"
echo "[$(date -Is)] means_calc finished rc=$rc"
exit $rc
