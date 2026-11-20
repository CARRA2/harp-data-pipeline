#!/usr/bin/env bash
# nhx_submit_ready.sh FILLROOT [--limit N] [--dry-run]     (run as nhx)
#
# Submits the archive script of every month marked ready_for_nhx under FILLROOT
# (the filler's scratch, e.g. /ec/res4/scratch/dnk8688/mars-pull/carra1) that nhx
# has not submitted before. Submitted scripts are recorded in
# $HOME/carra_archive_submitted.txt; job logs go to $HOME/carra_archive_logs/.
# Each script rechecks MARS before every request, so a resubmission is harmless.

set -uo pipefail
ROOT="${1:?usage: nhx_submit_ready.sh FILLROOT [--limit N] [--dry-run]}"; shift
LIMIT=1000; DRY=0
while [ $# -gt 0 ]; do case "$1" in --limit) LIMIT="$2"; shift 2;; --dry-run) DRY=1; shift;; *) echo "unknown $1"; exit 2;; esac; done
REC="$HOME/carra_archive_submitted.txt"; LOGS="$HOME/carra_archive_logs"
mkdir -p "$LOGS"; touch "$REC"
n=0
for S in "$ROOT"/*/*/fc_month.status; do
  grep -q '^ready_for_nhx' "$S" 2>/dev/null || continue
  W=$(dirname "$S")
  for script in "$W"/archive_*_as_nhx.sh; do
    [ -e "$script" ] || continue
    grep -qxF "$script" "$REC" && continue
    [ "$n" -lt "$LIMIT" ] || break 2
    if [ "$DRY" -eq 1 ]; then echo "would submit $script"; else
      jid=$(cd "$LOGS" && sbatch --parsable "$script") && echo "$script" >> "$REC" \
        && echo "submitted $script as $jid"
    fi
    n=$((n+1))
  done
done
echo "$n archive script(s) $( [ "$DRY" -eq 1 ] && echo 'would be ' )submitted; logs in $LOGS"
