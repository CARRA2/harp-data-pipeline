#!/usr/bin/env bash
# run_months.sh WORKLIST [--lanes N] [--limit M] [--ahead K] [--max-jobs J] [--serial-groups]
#                        [--census DIR | --full] [--retry-failed] [--dry-run]
#
# Production runner: fills whole months, all products, one pass per month.
# WORKLIST lines: "origin period [fields]" (from worklist.py).
#
# Each month fetches and computes only what it lacks, from its census report
# ($CENSUS/gaps_<origin>_<period>.yml, default $FILLROOT/census; month_needs.py):
# a month missing only FC daily sums stages and retrieves just the surface FC
# inputs (~15 GB) instead of all three groups (~750 GB). --full fetches every
# group as before; a month without a census report is fetched in full.
#
# Per month, as SLURM jobs (logs in $FILLROOT/<origin>/<period>/):
#   fetch    stage1->retrieve1, stage2->retrieve2, stage3->retrieve3
#            (the three groups in parallel; --serial-groups runs them one by one)
#   verify   month_verify.sbatch: field counts vs the manifest
#   compute  means_calc.sbatch, one job per level type, + fc_means.sbatch
#   finish   month_finish.sbatch: archive script for nhx, inputs deleted, status
#
# Load on MARS: N lanes. Within a lane a month's fetch starts only when the
# previous month's fetch is verified. Compute runs outside the lanes, so the
# next fetch does not wait for it. Disk: a lane's fetch also waits until the
# month K+1 places earlier in the lane has finished, so at most K+1 months of
# inputs per lane sit on scratch (K=--ahead, default 1).
# A failed fetch cancels that month's compute (--kill-on-invalid-dep) without
# blocking the lane; its finish job marks the month failed.
#
# Months already submitted (runner.jobs present) are skipped; --retry-failed
# resubmits the ones whose month.status starts with "failed". Lane state is kept
# in $FILLROOT/runner.lanes, so a later invocation queues behind running lanes.
# Watch with runner_status.sh; nhx archives ready months with nhx_submit_ready.sh.

set -uo pipefail
WL="${1:?usage: run_months.sh WORKLIST [--lanes N] [--limit M] [--ahead K] [--max-jobs J] [--serial-groups] [--retry-failed] [--dry-run]}"; shift
LANES=2; LIMIT=10; AHEAD=1; SERIAL=0; RETRY=0; DRY=0; FULL=0; CENSUS="${CENSUS:-}"
MAXJOBS=0   # --max-jobs J: stop before your queue would pass J jobs (SLURM's submit limit)
while [ $# -gt 0 ]; do
  case "$1" in
    --lanes) LANES="$2"; shift 2;;
    --limit) LIMIT="$2"; shift 2;;
    --ahead) AHEAD="$2"; shift 2;;
    --max-jobs) MAXJOBS="$2"; shift 2;;
    --serial-groups) SERIAL=1; shift;;
    --census) CENSUS="$2"; shift 2;;
    --full) FULL=1; shift;;
    --retry-failed) RETRY=1; shift;;
    --dry-run) DRY=1; shift;;
    *) echo "unknown option $1" >&2; exit 2;;
  esac
done
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; REPO="$(cd "$HERE/.." && pwd)"
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
GEN="$REPO/mars_scr/gen_mars_fetch.py"
CFG="${CFG:-$REPO/mars_scr/arxiv_fields.yml}"
PRODUCTS="${PRODUCTS-$REPO/config/moda_products_carra1.tsv}"   # drift guard; PRODUCTS= disables
LEVTYPES="${LEVTYPES:-sfc,sol,pl,hl,ml}"
: "${CENSUS:=$FILLROOT/census}"
. "$REPO/bin/ledger.sh"          # sets LEDGER (the team's file, or $FILLROOT/ledger.csv)
SB="sbatch --parsable --kill-on-invalid-dep=yes --export=ALL,FILLROOT=$FILLROOT,LEDGER=$LEDGER${PRODUCTS:+,PRODUCTS=$PRODUCTS}"
LANEFILE="$FILLROOT/runner.lanes"
mkdir -p "$FILLROOT"

alive() { [ -n "$1" ] && [ -n "$(squeue -h -j "$1" -o %i 2>/dev/null)" ]; }

# lane state: one line per lane "<last verify job> <finish job>,<finish job>,..."
declare -a LV LF
if [ -s "$LANEFILE" ] && [ "$DRY" -eq 0 ]; then
  i=0
  while read -r v f; do
    [ "$i" -lt "$LANES" ] || break
    alive "$v" && LV[$i]=$v
    keep=""
    for j in ${f//,/ }; do alive "$j" && keep="$keep${keep:+,}$j"; done
    LF[$i]=$keep
    i=$((i+1))
  done < "$LANEFILE"
fi
save_lanes() { : > "$LANEFILE"; for ((i=0; i<LANES; i++)); do echo "${LV[$i]:-} ${LF[$i]:-}" >> "$LANEFILE"; done; }

n=0; BUDGET=0; FAILED=0
while read -r ORIGIN PERIOD _; do
  [ -n "${ORIGIN:-}" ] || continue
  case "$ORIGIN" in \#*) continue;; esac
  W="$FILLROOT/$ORIGIN/$PERIOD"
  if ledger_taken_by_other "$PERIOD" "$ORIGIN"; then
    echo "skip $ORIGIN $PERIOD (held by $(ledger_row "$PERIOD" "$ORIGIN" | awk '{print $2" ("$1")"}') in $LEDGER)"; continue
  fi
  if [ -e "$W/runner.jobs" ]; then
    if [ "$RETRY" -eq 1 ] && grep -q '^failed' "$W/month.status" 2>/dev/null; then
      [ "$DRY" -eq 1 ] || mv "$W/runner.jobs" "$W/runner.jobs.$(date +%s)"
      echo "retry $ORIGIN $PERIOD ($(cut -d' ' -f1-3 "$W/month.status"))"
    else
      echo "skip $ORIGIN $PERIOD (already submitted)"; continue
    fi
  fi
  [ "$n" -lt "$LIMIT" ] || break

  # what this month needs (census), unless --full
  blocks=""; mlev="$LEVTYPES"; fc=1
  G="$CENSUS/gaps_${ORIGIN}_${PERIOD}.yml"
  if [ "$FULL" -eq 0 ] && [ -s "$G" ]; then
    eval "$(python3 "$REPO/bin/month_needs.py" "$G" | sed 's/^levtypes=/mlev=/')"
    if [ -z "$blocks" ]; then echo "skip $ORIGIN $PERIOD (census: nothing we produce is missing)"; continue; fi
  elif [ "$FULL" -eq 0 ]; then
    echo "note: no census report for $ORIGIN $PERIOD ($G): fetching every group"
  fi
  # the lane with the fewest months still to finish (balanced across calls,
  # e.g. the feeder adding a few months at a time)
  lane=0; best=999999
  for ((i=0; i<LANES; i++)); do
    c=0; [ -n "${LF[$i]:-}" ] && c=$(tr ',' '\n' <<< "${LF[$i]}" | grep -c .)
    [ "$c" -lt "$best" ] && { best=$c; lane=$i; }
  done

  # dependencies of this month's stages: previous fetch in the lane verified,
  # and the month AHEAD+1 places back in the lane finished (disk bound)
  deps=""
  [ -n "${LV[$lane]:-}" ] && deps="afterany:${LV[$lane]}"
  IFS=, read -r -a fins <<< "${LF[$lane]:-}"
  if [ "${#fins[@]}" -gt "$AHEAD" ]; then
    old=${fins[$(( ${#fins[@]} - AHEAD - 1 ))]}
    deps="$deps${deps:+,}afterany:$old"
  fi
  dep=""; [ -n "$deps" ] && dep="--dependency=$deps"

  if [ "$DRY" -eq 1 ]; then
    echo "would submit $ORIGIN $PERIOD in lane $lane ${dep}  [fetch: ${blocks:-all groups}; compute: ${mlev:-no AN}${mlev:+ AN}$( [ "$fc" = 1 ] && echo ' + FC')]"
    LV[$lane]="V$n"; LF[$lane]="${LF[$lane]:-}${LF[$lane]:+,}F$n"; n=$((n+1)); continue
  fi

  if [ "$MAXJOBS" -gt 0 ]; then              # at most 12 jobs per month
    q=$(squeue -h -u "$ME" 2>/dev/null | wc -l)
    if [ $((q + 12)) -gt "$MAXJOBS" ]; then
      echo "job budget reached: $q jobs queued, --max-jobs $MAXJOBS"; BUDGET=1; break
    fi
  fi
  mkdir -p "$W"
  python3 "$GEN" --period "$PERIOD" --origin "$ORIGIN" --config "$CFG" ${PRODUCTS:+--products "$PRODUCTS"} \
      ${blocks:+--only-blocks "$blocks"} --outdir "$W" > "$W/gen.log" 2>&1 \
      || { echo "gen FAILED for $ORIGIN $PERIOD (see $W/gen.log)"; continue; }
  rm -f "$W"/means/.done_*                  # markers of an earlier run
  printf 'blocks=%s\nlevtypes=%s\nfc=%s\n' "${blocks:-all}" "$mlev" "$fc" > "$W/needs.txt"
  jobs=(); rets=(); prev=""; ok=1
  for g in 1 2 3; do
    [ -e "$W/stage$g.sh" ] || continue        # group not needed this month
    sdep="$dep"
    if [ "$SERIAL" -eq 1 ] && [ -n "$prev" ]; then sdep="--dependency=afterok:$prev${deps:+,$deps}"; fi
    sj=$(cd "$W" && $SB $sdep "stage$g.sh") || { ok=0; break; }
    rj=$(cd "$W" && $SB --dependency=afterok:"$sj" "retrieve$g.sh") || { ok=0; jobs+=("$sj"); break; }
    jobs+=("$sj" "$rj"); rets+=("$rj"); prev=$rj
  done
  vj=""
  [ "$ok" -eq 1 ] && vj=$(cd "$W" && $SB --dependency=afterok:"$(IFS=:; echo "${rets[*]}")" \
                           "$REPO/bin/month_verify.sbatch" "$PERIOD" "$ORIGIN") || ok=0
  comp=()
  if [ "$ok" -eq 1 ]; then
    jobs+=("$vj")
    for lev in ${mlev//,/ }; do
      cj=$(cd "$W" && $SB --dependency=afterok:"$vj" "$REPO/bin/means_calc.sbatch" \
              "$PERIOD" "$ORIGIN" "$lev") || { ok=0; break; }
      comp+=("$cj")
    done
  fi
  if [ "$ok" -eq 1 ] && [ "$fc" = 1 ]; then
    fj=$(cd "$W" && $SB --dependency=afterok:"$vj" "$REPO/bin/fc_means.sbatch" "$PERIOD" "$ORIGIN") \
      && comp+=("$fj") || ok=0
  fi
  if [ "$ok" -eq 1 ]; then
    kj=$(cd "$W" && $SB --dependency=afterany:"$(IFS=:; echo "${comp[*]}")" \
            "$REPO/bin/month_finish.sbatch" "$PERIOD" "$ORIGIN" "${mlev:-none}" "$fc") || ok=0
  fi
  if [ "$ok" -ne 1 ]; then
    [ "${#jobs[@]}${#comp[@]}" != "00" ] && scancel "${jobs[@]}" "${comp[@]}" 2>/dev/null
    echo "sbatch FAILED for $ORIGIN $PERIOD: its jobs were cancelled; stopping (submit limit?)"
    FAILED=1; break
  fi
  jobs+=("${comp[@]}" "$kj")
  echo "${jobs[*]}" > "$W/runner.jobs"
  echo "submitted $(date -Is)" > "$W/month.status"
  ledger_set "$PERIOD" "$ORIGIN" running run_months
  chmod -R g+rX "$W" 2>/dev/null || true
  echo "$ORIGIN $PERIOD lane $lane: fetch ${rets[*]} -> verify $vj -> compute ${comp[*]} -> finish $kj"
  LV[$lane]=$vj; LF[$lane]="${LF[$lane]:-}${LF[$lane]:+,}$kj"
  save_lanes
  n=$((n+1))
done < "$WL"
echo "$n month(s) $( [ "$DRY" -eq 1 ] && echo 'would be ' )submitted in $LANES lane(s)"
[ "$FAILED" -eq 0 ] || exit 3
