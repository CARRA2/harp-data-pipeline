#!/usr/bin/env bash
# runner_status.sh [--verify] [--cleanup]
#
# State of every month the runners have touched ($FILLROOT/<origin>/<period>):
#   submitted (+ which jobs are queued/running) | fetched | ready_for_nhx
#   | nothing_to_archive | verified | failed ...
# --verify : for ready_for_nhx months, check MARS (gen_archive.py --check):
#            nothing of ours left to archive -> "verified" (nhx has archived it)
# --cleanup: for verified months, delete archive sources, daily files and any
#            remaining inputs (keeps monthly means, logs and status)

set -uo pipefail
VERIFY=0; CLEAN=0
for a in "$@"; do case "$a" in --verify) VERIFY=1;; --cleanup) CLEAN=1;; *) echo "unknown $a"; exit 2;; esac; done
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; REPO="$(cd "$HERE/.." && pwd)"
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
. "$REPO/bin/ledger.sh"

left_to_archive() {  # origin period -> fields we computed that MARS still lacks (-1: error)
  python3 "$REPO/mars_scr/gen_archive.py" --check --period "$2" --origin "$1" --workdir "$W" \
      --templates "$REPO/missing_data/mars_templates_carra1" 2>/dev/null \
    | sed -n 's/^[0-9]* archive requests, \([0-9]*\) fields.*/\1/p' | grep . || echo -1
}

declare -A count
printf '%-9s %-7s %s\n' ORIGIN PERIOD STATE
for S in "$FILLROOT"/*/*/month.status "$FILLROOT"/*/*/fc_month.status; do
  [ -e "$S" ] || continue
  W=$(dirname "$S"); P=$(basename "$W"); O=$(basename "$(dirname "$W")")
  state=$(cat "$S"); first=${state%% *}
  if { [ "$first" = submitted ] || [ "$first" = fetched ]; } && [ -e "$W/runner.jobs" ]; then
    q=$(squeue -h -j "$(tr ' ' ',' < "$W/runner.jobs")" -o "%j:%T" 2>/dev/null | paste -sd' ' -)
    state="submitted  ${q:-no job in queue: check logs in $W}"
  fi
  if [ "$VERIFY" -eq 1 ] && [ "$first" = ready_for_nhx ]; then
    left=$(left_to_archive "$O" "$P")
    if [ "$left" = 0 ]; then echo "verified $(date -Is) (was: $(cat "$S"))" > "$S"; state=$(cat "$S"); first=verified
      ledger_set "$P" "$O" verified archived
    else state="$state  [still missing in MARS: $left]"; fi
  fi
  if [ "$CLEAN" -eq 1 ] && [ "$first" = verified ]; then
    rm -rf "$W/archive_src" "$W"/means/day_sum.fc.*.grib2 "$W"/means/day_mean.an.*.grib2 \
           "$W"/means/daymeans.an.*.grib2 "$W"/means/_split_* "$W"/_fc_tmp "$W"/*.grb
    state="$state  [cleaned]"
  fi
  count[$first]=$(( ${count[$first]:-0} + 1 ))
  printf '%-9s %-7s %s\n' "$O" "$P" "$state"
done
echo; for k in "${!count[@]}"; do echo "$k: ${count[$k]}"; done | sort
