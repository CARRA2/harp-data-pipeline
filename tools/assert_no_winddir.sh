#!/usr/bin/env bash
# Guard: abort if any wind-direction parameter (260260 or 3031) appears in a
# generated MARS request / archive script. Wind direction is deliberately
# EXCLUDED from the means backfill (its means need the circular-average fix
# first). This guard turns a silent config regression into a loud failure, so
# the old naive-linear wind direction is never fetched or re-archived.
#
# Usage:
#   assert_no_winddir.sh <file-or-dir> [more...]
#     - a file: scanned directly
#     - a dir : all files under it are scanned
# Exit 0 if clean, 1 (and prints offenders) if wind direction is found.

set -uo pipefail

WDIR_IDS="260260|3031"

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <file-or-dir> [more...]" >&2
  exit 2
fi

# Collect the files to scan.
files=()
for path in "$@"; do
  if [[ -d "$path" ]]; then
    while IFS= read -r f; do files+=("$f"); done < <(find "$path" -type f)
  elif [[ -f "$path" ]]; then
    files+=("$path")
  else
    echo "WARN: not found, skipping: $path" >&2
  fi
done

[[ ${#files[@]} -eq 0 ]] && { echo "no files to scan" >&2; exit 2; }

# Match the ids as whole tokens (bounded by non-digits or line edges) so we do
# not false-match a longer number that merely contains them.
rc=0
for f in "${files[@]}"; do
  if grep -nEw "($WDIR_IDS)" "$f" >/dev/null 2>&1; then
    echo "ERROR: wind-direction param found in: $f"
    grep -nEw "($WDIR_IDS)" "$f" | sed 's/^/    /'
    rc=1
  fi
done

if [[ $rc -ne 0 ]]; then
  echo "ABORT: wind direction (260260/3031) must not appear in fill requests." >&2
  echo "       It is excluded from the backlog until the circular-mean fix lands." >&2
  exit 1
fi

echo "OK: no wind-direction params in scanned files"
exit 0