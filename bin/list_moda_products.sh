#!/usr/bin/env bash
# list_moda_products.sh - enumerate the OFFICIAL archived monthly-mean (moda)
# product set per (levtype, type) for a reference period, and print just the
# param ids. This is the authoritative an/fc product split that the means stage
# must key off (we only ever compute/archive what the archive actually stores).
#
#   list_moda_products.sh [PERIOD] [ORIGIN]   (defaults 201807 no-ar-cw)
#
# Writes /tmp/moda_<levtype>_<type>.params (one param id per line) and a combined
# /tmp/moda_products.tsv  (levtype  type  param).

set -uo pipefail
PERIOD="${1:-201807}"
ORIGIN="${2:-no-ar-cw}"
DATE="${PERIOD}01"
OUT=/tmp/moda_products.tsv
: > "$OUT"

for LEV in sfc sol pl ml hl; do
  for TYP in an fc; do
    raw=/tmp/moda_${LEV}_${TYP}.list
    mars > "$raw" 2>&1 <<EOF
list,
    class    = rr,
    database = marser,
    date     = ${DATE},
    expver   = prod,
    levtype  = ${LEV},
    origin   = ${ORIGIN},
    stream   = moda,
    type     = ${TYP}
EOF
    # the TABLE output has a "param" column; rows are lines whose last field is
    # the numeric paramId. Pull them from the table body.
    #   <missing> <length> . <month> <offset> <param>
    params=$(awk '
      /^[0-9]/ && NF>=6 { print $NF }      # table rows start with a digit (missing flag)
    ' "$raw" | grep -E "^[0-9]+$" | sort -n -u)
    pfile=/tmp/moda_${LEV}_${TYP}.params
    echo "$params" > "$pfile"
    n=$(echo "$params" | grep -c . || true)
    echo "===== ${LEV} ${TYP}: ${n} params ====="
    echo "$params" | paste -sd' '
    for p in $params; do printf "%s\t%s\t%s\n" "$LEV" "$TYP" "$p" >> "$OUT"; done
  done
done
echo
echo "combined matrix -> $OUT"
