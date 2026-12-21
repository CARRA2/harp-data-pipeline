#!/usr/bin/env bash
# validate_accum.sh - validate the accumulated fc monthly means against the
# archive for a present month, and classify each param's value-match so we know
# which need negative-clipping (archive clips non-negative quantities to 0).
#
#   validate_accum.sh PERIOD ORIGIN WORKDIR GMBIN [PARAM ...]
#       default params: all 23 accumulated
#
# For each param: compute (calc_accum_means.py), retrieve the official moda fc
# mean, grib_compare, and report:
#   MATCH        - identical to 1e-6 (no clip needed)
#   CLIP-NEG     - differs only by tiny (<1e-3) negatives where archive has >=0
#                  (archive clips; we should clip this param)
#   DIFF         - a real difference worth investigating
#
# Needs: calc_accum_means.py on the path given, grib_mean.x, mars.

set -uo pipefail
PERIOD="${1:?PERIOD}"; ORIGIN="${2:?ORIGIN}"; WORKDIR="${3:?WORKDIR}"; GMBIN="${4:?GMBIN}"
shift 4
PARAMS=("$@")
if [ "${#PARAMS[@]}" -eq 0 ]; then
  PARAMS=(228228 235015 260645 174008 260430 260259 235072 146 147 235019 \
          235071 47 260264 176 169 210 177 175 211 178 179 235017 235018)
fi
DATE="${PERIOD}01"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CALC="${CALC:-$HERE/calc_accum_means.py}"
mkdir -p "$WORKDIR/official"

printf '%-8s  %-10s  %s\n' PARAM VERDICT DETAIL
for P in "${PARAMS[@]}"; do
  ours="$WORKDIR/mon_mean.fc.${P}.sfc.${PERIOD}.grib2"
  off="$WORKDIR/official/official.fc.${P}.sfc.${PERIOD}.grib"

  # compute ours (no clipping) if missing
  if [ ! -f "$ours" ]; then
    python3 "$CALC" --period "$PERIOD" --origin "$ORIGIN" --params "$P" \
        --workdir "$WORKDIR" --gmbin "$GMBIN" >/dev/null 2>&1
  fi
  # official
  if [ ! -f "$off" ]; then
    mars >/dev/null 2>&1 <<EOF
retrieve, class=rr, database=marser, date=$DATE, expver=prod, levtype=sfc,
    origin=$ORIGIN, param=$P, stream=moda, type=fc, expect=1, target="$off"
EOF
  fi
  if [ ! -f "$ours" ] || [ ! -f "$off" ]; then
    printf '%-8s  %-10s  %s\n' "$P" "MISSING" "ours=$([ -f "$ours" ] && echo y || echo n) off=$([ -f "$off" ] && echo y || echo n)"
    continue
  fi

  # value compare
  cmp=$(grib_compare -c values -P -R values=1e-6 "$ours" "$off" 2>&1)
  if [ -z "$cmp" ]; then
    printf '%-8s  %-10s  %s\n' "$P" "MATCH" "identical to 1e-6"
    continue
  fi
  # how negative is OUR field, and does the archive have those as >=0?
  neg=$(grib_get_data "$ours" 2>/dev/null | awk 'NR>1 && $3<0 {n++; if($3<min)min=$3} END{printf "%d %g", n+0, min+0}')
  nneg=$(echo "$neg" | awk '{print $1}')
  nmin=$(echo "$neg" | awk '{print $2}')
  offneg=$(grib_get_data "$off" 2>/dev/null | awk 'NR>1 && $3<0 {n++} END{print n+0}')
  maxdiff=$(echo "$cmp" | grep -oE "max absolute diff. = [0-9.e+-]+" | head -1 | grep -oE "[0-9.e+-]+$")
  # classify: tiny negatives in ours, none/fewer in archive, small maxdiff
  if awk "BEGIN{exit !($maxdiff < 1e-3)}" 2>/dev/null && [ "${nneg:-0}" -gt 0 ] && [ "${offneg:-0}" -eq 0 ]; then
    printf '%-8s  %-10s  %s\n' "$P" "CLIP-NEG" "ourneg=$nneg(min=$nmin) offneg=$offneg maxdiff=$maxdiff"
  else
    printf '%-8s  %-10s  %s\n' "$P" "DIFF" "ourneg=${nneg:-?} offneg=${offneg:-?} maxdiff=${maxdiff:-?}"
  fi
done