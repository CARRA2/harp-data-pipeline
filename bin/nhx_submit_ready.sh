#!/usr/bin/env bash
# nhx_submit_ready.sh FILLROOT [--limit N] [--parallel K] [--dry-run]   (run as nhx)
#
# Submits the archive script of every month marked ready_for_nhx under FILLROOT
# (the filler's scratch, e.g. /ec/res4/scratch/dnk8688/mars-pull/carra1) that nhx
# has not submitted before. Submitted scripts are recorded in
# $HOME/carra_archive_submitted.txt; job logs go to $HOME/carra_archive_logs/.
# Each script rechecks MARS before every request, so a resubmission is harmless.
#
# At most K archive jobs run at once (default 3; the MARS team wants parallel but
# moderate archiving from our one archiving user): every script is submitted now,
# chained with SLURM dependencies into K lanes, behind any of nhx's archive jobs
# already queued.

set -uo pipefail
ROOT="${1:?usage: nhx_submit_ready.sh FILLROOT [--limit N] [--dry-run]}"; shift
LIMIT=1000; DRY=0; PAR=3
while [ $# -gt 0 ]; do case "$1" in --limit) LIMIT="$2"; shift 2;; --parallel) PAR="$2"; shift 2;;
  --dry-run) DRY=1; shift;; *) echo "unknown $1"; exit 2;; esac; done
# lanes start behind nhx's archive jobs that are already queued or running
declare -a tail
i=0
for j in $(squeue -h -u "$USER" -o "%i %j" 2>/dev/null | awk '$2 ~ /^carra_archive_/ {print $1}' | sort -n); do
  tail[$(( i % PAR ))]=$j; i=$((i+1))
done
REC="$HOME/carra_archive_submitted.txt"; LOGS="$HOME/carra_archive_logs"
mkdir -p "$LOGS"; touch "$REC"
n=0
for S in "$ROOT"/*/*/month.status "$ROOT"/*/*/fc_month.status; do
  [ -e "$S" ] || continue
  grep -q '^ready_for_nhx' "$S" 2>/dev/null || continue
  W=$(dirname "$S")
  for script in "$W"/archive_*_as_nhx.sh; do
    [ -e "$script" ] || continue
    # a regenerated script (e.g. after a compute rerun) has new content: submit it again
    key="$script $(md5sum < "$script" | cut -c1-32)"
    grep -qxF "$key" "$REC" && continue
    [ "$n" -lt "$LIMIT" ] || break 2
    lane=$(( n % PAR )); dep=""
    [ -n "${tail[$lane]:-}" ] && dep="--dependency=afterany:${tail[$lane]}"
    if [ "$DRY" -eq 1 ]; then echo "would submit $script (lane $lane ${dep})"; tail[$lane]="X$n"; else
      jid=$(cd "$LOGS" && sbatch --parsable $dep "$script") && echo "$key" >> "$REC" \
        && echo "submitted $script as $jid (lane $lane)" && tail[$lane]=$jid
    fi
    n=$((n+1))
  done
done
echo "$n archive script(s) $( [ "$DRY" -eq 1 ] && echo 'would be ' )submitted; logs in $LOGS"
