# ledger.sh - sourced by the runner scripts: keep $FILLROOT/ledger.csv (the
# same file fill_period.sh uses) up to date, one row per month.
#   ledger_set PERIOD ORIGIN STATUS STAGE
# STATUS: running | done | failed | verified. fill_period.sh refuses a month
# that is "running" here, so the two drivers never work on the same month.
ledger_set() {
  local L="$FILLROOT/ledger.csv" tmp
  mkdir -p "$FILLROOT"
  (
    flock -w 60 9 || exit 0
    [ -s "$L" ] || echo "period,origin,status,stage,owner,workdir,updated" > "$L"
    tmp="$L.tmp.$$"
    grep -v "^$1,$2," "$L" > "$tmp" || true
    echo "$1,$2,$3,$4,${USER:-$(id -un)},$FILLROOT/$2/$1,$(date -Is)" >> "$tmp"
    mv "$tmp" "$L"; chmod g+rw "$L" 2>/dev/null || true
  ) 9>"$FILLROOT/.ledger.lock"
}
