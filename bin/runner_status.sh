#!/usr/bin/env bash
# runner_status.sh [--verify] [--cleanup]
#
# State of every month the surface-FC runner has touched ($FILLROOT/<origin>/<period>):
#   submitted (+ which job is queued/running) | ready_for_nhx | nothing_to_archive
#   | verified | failed ...
# --verify : for ready_for_nhx months, ask MARS (find_gaps.py) whether surface-FC
#            gaps remain; none left -> state "verified" (i.e. nhx has archived it)
# --cleanup: for verified months, delete archive_src/, the daily-sum files and any
#            remaining *.grb (keeps monthly means and logs)

set -uo pipefail
VERIFY=0; CLEAN=0
for a in "$@"; do case "$a" in --verify) VERIFY=1;; --cleanup) CLEAN=1;; *) echo "unknown $a"; exit 2;; esac; done
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; REPO="$(cd "$HERE/.." && pwd)"
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"

remaining_fc() {  # origin period -> number of surface-FC fields still missing
  python3 "$REPO/mars_scr/find_gaps.py" --period "$2" --origin "$1" \
      --templates "$REPO/missing_data/mars_templates_carra1" --out "$W/gaps_after.yml" >/dev/null || { echo -1; return; }
  python3 - "$W/gaps_after.yml" <<'PY'
import sys, yaml
ACC={"228228","235015","260645","174008","260430","260259","235072","146","147","235019",
     "235071","47","260264","176","169","210","177","175","211","178","179","235017","235018"}
INS={"78","79","260648","260509"}
r=yaml.safe_load(open(sys.argv[1]))
print(sum(len(i["dates"]) for i in r["missing"] if i["status"]=="fill" and i["type"]=="fc"
          and i["levtype"]=="sfc" and (i["param"] in ACC or (i["stream"]=="moda" and i["param"] in INS))))
PY
}

declare -A count
printf '%-9s %-7s %s\n' ORIGIN PERIOD STATE
for S in "$FILLROOT"/*/*/fc_month.status; do
  [ -e "$S" ] || continue
  W=$(dirname "$S"); P=$(basename "$W"); O=$(basename "$(dirname "$W")")
  state=$(cat "$S"); first=${state%% *}
  if [ "$first" = submitted ] && [ -e "$W/runner.jobs" ]; then
    q=$(squeue -h -j "$(tr ' ' ',' < "$W/runner.jobs")" -o "%j:%T" 2>/dev/null | paste -sd' ' -)
    state="submitted  ${q:-no job in queue: check logs in $W}"
  fi
  if [ "$VERIFY" -eq 1 ] && [ "$first" = ready_for_nhx ]; then
    left=$(remaining_fc "$O" "$P")
    if [ "$left" = 0 ]; then echo "verified $(date -Is) (was: $(cat "$S"))" > "$S"; state=$(cat "$S"); first=verified
    else state="$state  [still missing in MARS: $left]"; fi
  fi
  if [ "$CLEAN" -eq 1 ] && [ "$first" = verified ]; then
    rm -rf "$W/archive_src" "$W"/means/day_sum.fc.*.grib2 "$W"/*.grb
    state="$state  [cleaned]"
  fi
  count[$first]=$(( ${count[$first]:-0} + 1 ))
  printf '%-9s %-7s %s\n' "$O" "$P" "$state"
done
echo; for k in "${!count[@]}"; do echo "$k: ${count[$k]}"; done | sort
