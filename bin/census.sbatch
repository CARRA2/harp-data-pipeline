#!/usr/bin/env bash
#SBATCH --job-name=census
#SBATCH --qos=nf
#SBATCH --time=12:00:00
#SBATCH --mem=8G
#SBATCH --output=%x.%j.out
#SBATCH --error=%x.%j.out
#
# census.sbatch - gap report for every month of the CARRA1 record.
#
#   sbatch bin/census.sbatch ["no-ar-cw no-ar-ce"] [FIRSTYEAR] [LASTYEAR]
#
# One MARS `list` per completeness template per year (metadata only: no tape,
# no data), strictly one request at a time. Writes
# $FILLROOT/census/gaps_<origin>_<YYYYMM>.yml. Resumable: a year whose 12 (or
# fewer, at the record ends) month files exist is skipped.
# Summarise with: python3 bin/census_summary.py $FILLROOT/census

set -uo pipefail
ORIGINS="${1:-no-ar-cw no-ar-ce}"
Y0="${2:-1990}"; Y1="${3:-2025}"

if [ -z "${REPO:-}" ]; then
  _self="$(scontrol show job "$SLURM_JOB_ID" 2>/dev/null | sed -n 's/.*Command=\([^ ]*\).*/\1/p')"
  [ -n "$_self" ] || _self="${BASH_SOURCE[0]}"
  REPO="$(cd "$(dirname "$_self")/.." && pwd)"
fi
: "${FILLROOT:=${SCRATCH:?SCRATCH not set}/mars-pull/carra1}"
OUT="$FILLROOT/census"; mkdir -p "$OUT"
TEMPLATES="$REPO/missing_data/mars_templates_carra1"
module load ecmwf-toolbox python3

echo "[$(date -Is)] census: origins=$ORIGINS years=$Y0..$Y1 out=$OUT"
fails=0
for O in $ORIGINS; do
  for Y in $(seq "$Y0" "$Y1"); do
    want=12; [ "$Y" = 1990 ] && want=4          # record starts 1990-09
    have=$(ls "$OUT"/gaps_${O}_${Y}??.yml 2>/dev/null | wc -l)
    if [ "$have" -ge "$want" ]; then echo "$O $Y: done earlier, skipped"; continue; fi
    python3 -u "$REPO/mars_scr/find_gaps.py" --year "$Y" --origin "$O" \
        --templates "$TEMPLATES" --outdir "$OUT" \
      || { echo "$O $Y: FAILED"; fails=$((fails+1)); }
  done
done
chmod -R g+rX "$OUT" 2>/dev/null || true
echo "[$(date -Is)] census finished, failed years: $fails"
[ "$fails" -eq 0 ]
