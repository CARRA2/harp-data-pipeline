#!/usr/bin/env bash
#SBATCH --job-name=month_finish
#SBATCH --qos=nf
#SBATCH --time=02:00:00
#SBATCH --mem=8G
#SBATCH --output=%x.%j.out
#SBATCH --error=%x.%j.out
#
# month_finish.sbatch PERIOD ORIGIN LEVTYPES FC - last job of a month (run_months.sh).
# LEVTYPES: AN level types computed this month ("none" for none); FC: 1 if the FC
# products were computed.
# Runs after all compute jobs, whatever their outcome:
#   1. which computes succeeded (markers written by means_calc / fc_means),
#   2. gen_archive.py: the nhx archive script for the missing fields we have,
#   3. if every compute succeeded, deletes the fetched inputs (*.grb),
#   4. writes $WORK/month.status.

set -uo pipefail
PERIOD="${1:?PERIOD}"; ORIGIN="${2:?ORIGIN}"; LEVTYPES="${3:-sfc,sol,pl,hl,ml}"; FC="${4:-1}"
[ "$LEVTYPES" = none ] && LEVTYPES=""
if [ -z "${REPO:-}" ]; then
  _self="$(scontrol show job "$SLURM_JOB_ID" 2>/dev/null | sed -n 's/.*Command=\([^ ]*\).*/\1/p')"
  [ -n "$_self" ] || _self="${BASH_SOURCE[0]}"
  REPO="$(cd "$(dirname "$_self")/.." && pwd)"
fi
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
W="$FILLROOT/$ORIGIN/$PERIOD"
module load ecmwf-toolbox python3
. "$REPO/bin/ledger.sh"
status() {   # also the ledger: failed... -> failed, anything else -> done
  echo "$* $(date -Is)" > "$W/month.status"; chmod g+r "$W/month.status"; echo "STATUS: $*"
  case "$1" in failed) ledger_set "$PERIOD" "$ORIGIN" failed "$1";;
               *)      ledger_set "$PERIOD" "$ORIGIN" done "$1";; esac
}

if grep -q 'empty=[1-9]' "$W/fetch_counts.txt" 2>/dev/null || [ ! -s "$W/fetch_counts.txt" ]; then
  # a failed group leaves the month's other fetch jobs running for nothing
  others=$(tr ' ' '\n' < "$W/runner.jobs" 2>/dev/null | grep -vx "${SLURM_JOB_ID:-x}" | paste -sd' ')
  [ -n "$others" ] && scancel $others 2>/dev/null
  status "failed fetch (see RETRIEVE lines in mars_ret_*.out; remaining fetch jobs cancelled)"; exit 1
fi
short=""; grep -q 'short=[1-9]' "$W/fetch_counts.txt" && short=" short_input"

failed=()
for lev in ${LEVTYPES//,/ }; do
  [ -e "$W/means/.done_an_$lev" ] || failed+=("an_$lev")
done
[ "$FC" != 1 ] || [ -e "$W/means/.done_fc" ] || failed+=("fc")

out=$(python3 -u "$REPO/mars_scr/gen_archive.py" --period "$PERIOD" --origin "$ORIGIN" \
        --workdir "$W" --templates "$REPO/missing_data/mars_templates_carra1" 2>&1)
gen_rc=$?
echo "$out" | tee "$W/gen_archive.log"
[ "$gen_rc" -eq 0 ] || { status "failed gen_archive (see gen_archive.log)"; exit 1; }
nreq=$(echo "$out" | sed -n 's/^\([0-9]*\) archive requests, \([0-9]*\) fields.*/\1/p')
nfld=$(echo "$out" | sed -n 's/^\([0-9]*\) archive requests, \([0-9]*\) fields.*/\2/p')
nmis=$(echo "$out" | grep -c 'NOT archived')
extra="$short"; [ "$nmis" -gt 0 ] && extra="$extra paramId_mismatch=$nmis"

if [ "${#failed[@]}" -eq 0 ]; then
  rm -f "$W"/*.grb                         # inputs no longer needed
  rm -rf "$W"/means/_split_* "$W"/_fc_tmp
else
  extra="$extra compute_failed=$(IFS=,; echo "${failed[*]}") inputs_kept"
fi
chmod -R g+rX "$W" 2>/dev/null || true

if [ "${nreq:-0}" -gt 0 ]; then
  status "ready_for_nhx requests=$nreq fields=$nfld$extra"
elif [ "${#failed[@]}" -gt 0 ]; then
  status "failed$extra"; exit 1
else
  status "nothing_to_archive$extra"
fi
exit 0
