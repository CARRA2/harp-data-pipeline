#!/usr/bin/env bash
# claim_months.sh WORKLIST [--limit N] [--out FILE] [--dry-run]
# claim_months.sh ORIGIN PERIOD|FIRST-LAST ... [--limit N] [--out FILE] [--dry-run]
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
#   bin/claim_months.sh no-ar-ce 199602 199605-199612      # specific months
#   bin/run_months.sh $FILLROOT/claimed.txt --census $C --lanes 1 --limit 100
#
# FILE always lists every month you hold as planned (from earlier claims too),
# so claiming more adds to it.

set -uo pipefail
USAGE="usage: claim_months.sh WORKLIST | ORIGIN PERIOD|FIRST-LAST ...  [--limit N] [--out FILE] [--dry-run]"
LIMIT=50; OUT=""; DRY=0; POS=()
while [ $# -gt 0 ]; do case "$1" in --limit) LIMIT="$2"; shift 2;; --out) OUT="$2"; shift 2;;
  --dry-run) DRY=1; shift;; -*) echo "unknown option $1" >&2; exit 2;;
  *) POS+=("$1"); shift;; esac; done
[ ${#POS[@]} -ge 1 ] || { echo "$USAGE" >&2; exit 2; }
months() {   # FIRST LAST (YYYYMM) -> one period per line
  local y=${1:0:4} m=$((10#${1:4:2}))
  while [ "$(printf '%04d%02d' "$y" "$m")" -le "$2" ]; do
    printf '%04d%02d\n' "$y" "$m"; m=$((m+1)); [ $m -le 12 ] || { m=1; y=$((y+1)); }
  done
}
if [ ${#POS[@]} -eq 1 ]; then
  WL="${POS[0]}"; [ -r "$WL" ] || { echo "cannot read $WL" >&2; exit 2; }
else                                    # ORIGIN PERIOD... : build the list here
  case "${POS[0]}" in no-ar-*) ;; *) echo "$USAGE" >&2; exit 2;; esac
  WL="$(mktemp)"; trap 'rm -f "$WL"' EXIT
  for a in "${POS[@]:1}"; do
    case "$a" in
      [0-9][0-9][0-9][0-9][0-9][0-9]) echo "${POS[0]} $a" ;;
      [0-9][0-9][0-9][0-9][0-9][0-9]-[0-9][0-9][0-9][0-9][0-9][0-9])
        months "${a%-*}" "${a#*-}" | sed "s/^/${POS[0]} /" ;;
      *) echo "not a period or range: $a" >&2; exit 2 ;;
    esac
  done > "$WL"
fi
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
. "$HERE/ledger.sh"
: "${OUT:=$FILLROOT/claimed.txt}"
n=0; mine=0; others=0
while read -r o p f; do
  [ -n "${o:-}" ] || continue
  case "$o" in \#*) continue;; esac
  read -r st ow <<< "$(ledger_row "$p" "$o")"
  if [ -n "$st" ] && [ "$ow" = "$ME" ] && [ "$st" != failed ]; then
    mine=$((mine+1))                               # already yours
    continue
  fi
  if ledger_taken_by_other "$p" "$o"; then
    others=$((others+1)); echo "taken: $o $p ($st by $ow)"; continue
  fi
  [ "$n" -lt "$LIMIT" ] || break
  if [ "$DRY" -eq 1 ]; then echo "would claim $o $p"
  else ledger_set "$p" "$o" planned claimed; fi
  n=$((n+1))
done < "$WL"
echo "$n month(s) $( [ "$DRY" -eq 1 ] && echo 'would be ' )claimed for $ME; $mine already yours; $others held by others"
if [ "$DRY" -eq 0 ]; then              # all months you hold as planned, oldest first
  awk -F, -v me="$ME" 'NR>1 {st[$2" "$1]=$3; ow[$2" "$1]=$5}
    END {for (k in st) if (st[k]=="planned" && ow[k]==me) print k}' "$LEDGER" \
    | sort -k2 -k1 > "$OUT"
  echo "list: $OUT ($(wc -l < "$OUT") planned month(s) of yours)   ledger: $LEDGER"
fi
