#!/usr/bin/env bash
# retrieve_moda_official.sh - pull the OFFICIAL archived sfc an monthly means
# for the validation period, one file per param, so calc_means_clean.py's output
# can be compared field-by-field.
#
#   retrieve_moda_official.sh PERIOD ORIGIN OUTDIR
#       PERIOD  YYYYMM
#       ORIGIN  no-ar-cw | no-ar-ce
#       OUTDIR  where to write official.an.<param>.sfc.<period>.grib
#
# Params: the 4 safest plain (non-accumulated) sfc an params, confirmed present
# by cost_moda_validate.sh:
#   134 surface pressure, 151 MSLP, 167 2m temperature, 235 skin temperature

set -uo pipefail
PERIOD="${1:?PERIOD YYYYMM}"
ORIGIN="${2:?ORIGIN}"
OUTDIR="${3:?OUTDIR}"
[[ "$PERIOD" =~ ^[0-9]{6}$ ]] || { echo "PERIOD must be YYYYMM" >&2; exit 2; }
mkdir -p "$OUTDIR"
DATE="${PERIOD}01"

for P in 134 151 167 235; do
  TGT="$OUTDIR/official.an.${P}.sfc.${PERIOD}.grib"
  echo ">>> retrieving official moda mean: param $P -> $TGT"
  mars <<EOF
retrieve,
    class    = rr,
    database = marser,
    date     = ${DATE},
    expver   = prod,
    levtype  = sfc,
    origin   = ${ORIGIN},
    param    = ${P},
    stream   = moda,
    type     = an,
    expect   = 1,
    target   = "${TGT}"
EOF
done
echo
echo ">>> done. compare each against calc_means_clean.py output, e.g.:"
echo "    grib_compare -P \$VWORK/means/mon_mean.an.167.sfc.${PERIOD}.grib2 $OUTDIR/official.an.167.sfc.${PERIOD}.grib"