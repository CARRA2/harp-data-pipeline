#!/usr/bin/env bash
#SBATCH --job-name=fc_means
#SBATCH --qos=nf
#SBATCH --time=02:00:00
#SBATCH --mem=16G
#SBATCH --output=%x.%j.out
#SBATCH --error=%x.%j.out
#
# fc_means.sbatch - the 27 FC sfc monthly means for one period (survives logout).
#
#   sbatch bin/fc_means.sbatch PERIOD ORIGIN
#
# Computes the 23 accumulated + 4 instantaneous FC products locally with
# calc_fc_means.py from FC_ACC_SFC_/FC_INSTA_SFC_<period>.grb, which the fetch
# stage retrieves together with the surface analyses. No MARS requests here.
# Output: $WORK/means/mon_mean.fc.<param>.sfc.<period>.grib2 (27 monthly) and
# $WORK/means/day_sum.fc.<param>.sfc.<period>.grib2 (23 daily-sum files, one field per day).

set -uo pipefail
PERIOD="${1:?usage: sbatch fc_means.sbatch PERIOD ORIGIN}"
ORIGIN="${2:?ORIGIN required (no-ar-cw | no-ar-ce)}"

# REPO from this script's own location (ECMWF sets SBATCH_EXPORT=NONE, and SLURM
# runs a spooled copy, so ask scontrol for the original path).
if [ -z "${REPO:-}" ]; then
  _self="$(scontrol show job "$SLURM_JOB_ID" 2>/dev/null | sed -n 's/.*Command=\([^ ]*\).*/\1/p')"
  [ -n "$_self" ] || _self="${BASH_SOURCE[0]}"
  REPO="$(cd "$(dirname "$_self")/.." && pwd)"
fi
: "${FILLROOT:=${SCRATCH:?SCRATCH not set}/mars-pull/carra1}"
WORK="$FILLROOT/$ORIGIN/$PERIOD"

module load ecmwf-toolbox python3
echo "[$(date -Is)] fc_means: period=$PERIOD origin=$ORIGIN WORK=$WORK"
for f in FC_ACC_SFC_$PERIOD.grb FC_INSTA_SFC_$PERIOD.grb; do
  [ -s "$WORK/$f" ] || { echo "ERROR: missing input $WORK/$f (run the fetch stage first)" >&2; exit 2; }
done
mkdir -p "$WORK/means"
rm -f "$WORK/means/.done_fc"                       # set again only on success

# local compute from the fetched inputs: no MARS requests
LOGF="$WORK/fc_means.$PERIOD.log"
python3 -u "$REPO/means_scr/calc_fc_means.py" --period "$PERIOD" --workdir "$WORK" --daily \
    2>&1 | tee "$LOGF"
[ "${PIPESTATUS[0]}" -eq 0 ] || { echo "FC means failed"; exit 1; }
# monthly means skipped because fewer than 27 days exist are expected, not errors
nskip=$(sed -n 's/^SKIPPED: //p' "$LOGF" | wc -w)

ACC="228228 235015 260645 174008 260430 260259 235072 146 147 235019 235071 47 260264 176 169 210 177 175 211 178 179 235017 235018"
n=0; nd=0
for P in $ACC 78 79 260648 260509; do
  [ -s "$WORK/means/mon_mean.fc.$P.sfc.$PERIOD.grib2" ] && n=$((n+1))
done
for P in $ACC; do
  [ -s "$WORK/means/day_sum.fc.$P.sfc.$PERIOD.grib2" ] && nd=$((nd+1))
done
echo "[$(date -Is)] fc_means: $n/27 FC monthly means ($nskip skipped, under 27 days), $nd/23 daily-sum files"
[ "$((n + nskip))" -eq 27 ] && [ "$nd" -eq 23 ] || { echo "ERROR: incomplete FC output"; exit 1; }
touch "$WORK/means/.done_fc"        # success marker for the finish job
echo "[$(date -Is)] fc_means finished rc=0"
