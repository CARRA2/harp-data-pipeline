#!/usr/bin/env bash
# validate_fc.sh - compare the 27 FC monthly means for a period with the archive.
#
#   validate_fc.sh PERIOD ORIGIN [WORK]
#       WORK  period dir (default $FILLROOT/$ORIGIN/$PERIOD); our files are read
#             from WORK/means/mon_mean.fc.<param>.sfc.<period>.grib2
#
# Fast: the official fields are fetched in ONE MARS request (27 small moda
# fields, cached in WORK/official_fc for reruns), then compared locally.
# Verdict per param:
#   MATCH     grib_compare -P silent (header and values identical)
#   ROUNDING  values differ by at most 3 packing steps, header identical
#   HEADER    a header key differs (listed)
#   DIFF      values differ by more than 3 packing steps
#   MISSING   our file or the official field is absent
# Exit status 0 only if every param is MATCH or ROUNDING.
# Known for 201807 no-ar-cw: 178 is DIFF (archived field differs; 202307 matches).

set -uo pipefail
PERIOD="${1:?usage: validate_fc.sh PERIOD ORIGIN [WORK]}"
ORIGIN="${2:?ORIGIN}"
WORK="${3:-${FILLROOT:-${SCRATCH:?}/mars-pull/carra1}/$ORIGIN/$PERIOD}"
OFF="$WORK/official_fc"; mkdir -p "$OFF"
PARAMS=(228228 235015 260645 174008 260430 260259 235072 146 147 235019 235071
        47 260264 176 169 210 177 175 211 178 179 235017 235018
        78 79 260648 260509)

all="$OFF/moda_fc_all.grib"
if [ ! -s "$all" ]; then
  echo "fetching the official moda fc fields (one request)..."
  mars > "$OFF/mars.log" 2>&1 <<MEOF
retrieve, class=rr, database=marser, date=${PERIOD}01, expver=prod,
    levtype=sfc, origin=$ORIGIN, stream=moda, type=fc,
    param=$(IFS=/; echo "${PARAMS[*]}"), target="$all"
MEOF
  [ -s "$all" ] || { echo "official retrieve failed, see $OFF/mars.log"; exit 2; }
  grib_copy "$all" "$OFF/official.fc.[paramId].grib"
fi

bad=0
printf '%-8s %-9s %s\n' PARAM VERDICT DETAIL
for P in "${PARAMS[@]}"; do
  ours="$WORK/means/mon_mean.fc.$P.sfc.$PERIOD.grib2"
  off="$OFF/official.fc.$P.grib"
  if [ ! -s "$ours" ] || [ ! -s "$off" ]; then
    printf '%-8s %-9s %s\n' "$P" MISSING "ours=$([ -s "$ours" ] && echo y || echo n) official=$([ -s "$off" ] && echo y || echo n)"
    bad=1; continue
  fi
  out=$(grib_compare -P "$ours" "$off" 2>&1)
  if [ -z "$out" ]; then printf '%-8s %-9s\n' "$P" MATCH; continue; fi
  hdr=$(echo "$out" | grep -oE '^ *(long|string|double|bytes) \[[A-Za-z0-9_]+\]' \
        | grep -oE '\[[A-Za-z0-9_]+\]' | tr -d '[]' \
        | grep -vxE 'values|codedValues|referenceValue|binaryScaleFactor|decimalScaleFactor|totalLength|section7Length|packingError' \
        | sort -u | paste -sd, -)
  md=$(echo "$out" | grep -oE 'max absolute diff\. = [0-9.eE+-]+' | head -1 | awk '{print $NF}')
  bsf=$(grib_get -p binaryScaleFactor "$ours")
  steps=$(awk -v d="${md:-0}" -v b="$bsf" 'BEGIN{printf "%.1f", d/(2^b)}')
  if [ -n "$hdr" ]; then
    printf '%-8s %-9s %s\n' "$P" HEADER "keys: $hdr"; bad=1
  elif awk -v s="$steps" 'BEGIN{exit !(s<=3)}'; then
    printf '%-8s %-9s %s\n' "$P" ROUNDING "max diff $md = $steps packing steps"
  else
    printf '%-8s %-9s %s\n' "$P" DIFF "max diff $md = $steps packing steps"; bad=1
  fi
done
exit $bad
