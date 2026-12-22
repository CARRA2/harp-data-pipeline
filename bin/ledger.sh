# ledger.sh - sourced by the runner scripts: the team's shared ledger of months,
# one row per month: period,origin,status,stage,owner,workdir,updated
#
# Where: $LEDGER if set (the team's shared file, e.g. on a group-writable PERM
# folder), else $FILLROOT/ledger.csv (one person alone). fill_period.sh reads the
# same variable. STATUS: planned | running | done | failed | verified.
# A month whose row belongs to someone else and is not "failed" is theirs: the
# runner and claim_months.sh leave it alone.

: "${LEDGER:=${FILLROOT:?FILLROOT not set}/ledger.csv}"
ME="${USER:-$(id -un)}"

ledger_set() {   # ledger_set PERIOD ORIGIN STATUS STAGE [OWNER]
  # follow a symlink ($FILLROOT/ledger.csv -> the team's file) so the rewrite
  # below replaces the shared file, not the link
  local L tmp owner="${5:-$ME}"
  L="$(readlink -f "$LEDGER" 2>/dev/null || echo "$LEDGER")"
  mkdir -p "$(dirname "$L")"
  (
    flock -w 60 9 || { echo "ledger busy: $L" >&2; exit 1; }
    [ -s "$L" ] || echo "period,origin,status,stage,owner,workdir,updated" > "$L"
    tmp="$L.tmp.$$"
    grep -v "^$1,$2," "$L" > "$tmp" || true
    echo "$1,$2,$3,$4,$owner,${FILLROOT:-}/$2/$1,$(date -Is)" >> "$tmp"
    mv "$tmp" "$L"; chmod g+rw "$L" 2>/dev/null || true
  ) 9>>"$L.lock"
  chmod g+rw "$L.lock" 2>/dev/null || true
}

ledger_row() {   # ledger_row PERIOD ORIGIN -> "status owner" (empty if none)
  [ -s "$LEDGER" ] || return 0
  grep "^$1,$2," "$LEDGER" | tail -1 | awk -F, '{print $3, $5}'
}

ledger_taken_by_other() {   # true if another person holds the month
  local st ow
  read -r st ow <<< "$(ledger_row "$1" "$2")"
  [ -n "$st" ] && [ "$ow" != "$ME" ] && [ "$st" != failed ]
}
