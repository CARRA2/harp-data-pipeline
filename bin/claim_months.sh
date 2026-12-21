#!/usr/bin/env bash
# claim_months.sh WORKLIST [--limit N] [--out FILE] [--dry-run]
#
# Claim months for yourself in the team's shared ledger ($LEDGER) before
# running them: each month of WORKLIST ("origin period [fields]") that nobody
# holds, or whose holder marked it failed, gets a row "planned" with you as
# owner, up to N months (default 50). The claimed months are written to FILE
# (default $FILLROOT/claimed.txt) to give to run_months.sh. Months held by
# someone else are skipped and listed.
#
#   export LEDGER=/perm/<owner>/CARRA1/shared/ledger.csv    # the team's file
#   bin/claim_months.sh $FILLROOT/worklist.txt --limit 100
#   bin/run_months.sh $FILLROOT/claimed.txt --census $C --lanes 1 --limit 100

set -uo pipefail
WL="${1:?usage: claim_months.sh WORKLIST [--limit N] [--out FILE] [--dry-run]}"; shift
LIMIT=50; OUT=""; DRY=0
while [ $# -gt 0 ]; do case "$1" in --limit) LIMIT="$2"; shift 2;; --out) OUT="$2"; shift 2;;
  --dry-run) DRY=1; shift;; *) echo "unknown option $1" >&2; exit 2;; esac; done
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
. "$HERE/ledger.sh"
: "${OUT:=$FILLROOT/claimed.txt}"
[ "$DRY" -eq 1 ] || : > "$OUT"
n=0; mine=0; others=0
while read -r o p f; do
  [ -n "${o:-}" ] || continue
  case "$o" in \#*) continue;; esac
  read -r st ow <<< "$(ledger_row "$p" "$o")"
  if [ -n "$st" ] && [ "$ow" = "$ME" ] && [ "$st" != failed ]; then
    mine=$((mine+1)); continue                     # already yours
  fi
  if ledger_taken_by_other "$p" "$o"; then
    others=$((others+1)); echo "taken: $o $p ($st by $ow)"; continue
  fi
  [ "$n" -lt "$LIMIT" ] || break
  if [ "$DRY" -eq 1 ]; then echo "would claim $o $p"
  else ledger_set "$p" "$o" planned claimed; echo "$o $p ${f:-}" >> "$OUT"; fi
  n=$((n+1))
done < "$WL"
echo "$n month(s) $( [ "$DRY" -eq 1 ] && echo 'would be ' )claimed for $ME; $mine already yours; $others held by others"
[ "$DRY" -eq 1 ] || echo "list: $OUT   ledger: $LEDGER"
