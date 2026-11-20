#!/usr/bin/env bash
#SBATCH --job-name=fc_month
#SBATCH --qos=nf
#SBATCH --time=02:00:00
#SBATCH --mem=16G
#SBATCH --output=%x.%j.out
#SBATCH --error=%x.%j.out
#
# fc_month.sbatch PERIOD ORIGIN - process one fetched month for the surface-FC
# run: compute the FC daily sums + monthly means, generate the nhx archive script
# for missing fields, delete the big inputs, record the state in
# $WORK/fc_month.status. Submitted by run_surface_fc.sh after retrieve2.

set -uo pipefail
PERIOD="${1:?PERIOD}"; ORIGIN="${2:?ORIGIN}"
if [ -z "${REPO:-}" ]; then
  _self="$(scontrol show job "$SLURM_JOB_ID" 2>/dev/null | sed -n 's/.*Command=\([^ ]*\).*/\1/p')"
  [ -n "$_self" ] || _self="${BASH_SOURCE[0]}"
  REPO="$(cd "$(dirname "$_self")/.." && pwd)"
fi
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
W="$FILLROOT/$ORIGIN/$PERIOD"
module load ecmwf-toolbox python3
status() { echo "$* $(date -Is)" > "$W/fc_month.status"; chmod g+r "$W/fc_month.status"; echo "STATUS: $*"; }

for f in FC_ACC_SFC_$PERIOD.grb FC_INSTA_SFC_$PERIOD.grb; do
  [ -s "$W/$f" ] || { status "failed missing_input:$f"; exit 1; }
done

python3 -u "$REPO/means_scr/calc_fc_means.py" --period "$PERIOD" --workdir "$W" --daily
calc_rc=$?
out=$(python3 -u "$REPO/mars_scr/gen_archive.py" --period "$PERIOD" --origin "$ORIGIN" \
        --workdir "$W" --templates "$REPO/missing_data/mars_templates_carra1" 2>&1)
gen_rc=$?
echo "$out"
[ "$gen_rc" -eq 0 ] || { status "failed gen_archive"; exit 1; }
nreq=$(echo "$out" | sed -n 's/^\([0-9]*\) archive requests, \([0-9]*\) fields.*/\1/p')
nfld=$(echo "$out" | sed -n 's/^\([0-9]*\) archive requests, \([0-9]*\) fields.*/\2/p')

if [ "$calc_rc" -eq 0 ]; then
  rm -f "$W"/FC_ACC_SFC_"$PERIOD".grb "$W"/FC_INSTA_SFC_"$PERIOD".grb   # inputs no longer needed
  partial=""
else
  partial=" partial(calc_rc=$calc_rc,inputs_kept)"
fi
chmod -R g+rX "$W" 2>/dev/null || true
nmis=$(echo "$out" | grep -c 'NOT archived')
[ "$nmis" -gt 0 ] && partial="$partial paramId_mismatch=$nmis"
if [ "$calc_rc" -ne 0 ] && [ "${nreq:-0}" -eq 0 ]; then
  status "failed calc_fc_means(rc=$calc_rc) inputs_kept"; exit 1
elif [ "${nreq:-0}" -gt 0 ]; then
  status "ready_for_nhx requests=$nreq fields=$nfld$partial"
else
  status "nothing_to_archive$partial"
fi
exit 0
