#!/usr/bin/env bash
# cost_moda_validate.sh - confirm the OFFICIAL archived sfc monthly mean exists
# for a candidate validation period, cheaply (list,output=cost -- no tape, no data).
#
#   cost_moda_validate.sh PERIOD [ORIGIN]
#       PERIOD  YYYYMM  (default 201807)
#       ORIGIN  no-ar-cw (default) | no-ar-ce
#
# We validate calc_means_clean.py against numbers that already exist: pick a
# present month, compute our mean from the OPER source, and grib_compare it to
# the archived moda mean. This precheck confirms that archived mean is there to
# compare against, using the 4 safest plain (non-accumulated) sfc an params:
#   134 surface pressure, 151 MSLP, 167 2m temperature, 235 skin temperature
# (all 1.7% months-missing, present in both marser and marssc).
#
# A monthly mean is ONE field per param, so expect = 4 fields exactly.

set -uo pipefail
PERIOD="${1:-201807}"
ORIGIN="${2:-no-ar-cw}"
[[ "$PERIOD" =~ ^[0-9]{6}$ ]] || { echo "PERIOD must be YYYYMM" >&2; exit 2; }

DATE="${PERIOD}01"
PARAMS="134/151/167/235"          # 4 plain sfc an params -> expect 4 fields

mars <<EOF
list,
    output   = cost,
    class    = rr,
    database = marser,
    date     = ${DATE},
    expver   = prod,
    levtype  = sfc,
    origin   = ${ORIGIN},
    param    = ${PARAMS},
    stream   = moda,
    type     = an
EOF
echo
echo ">>> expect number_of_fields = 4 (one monthly-mean field per param)."
echo ">>> if 4: the official mean for ${PERIOD} ${ORIGIN} exists -> good validation target."
echo ">>> if 0: pick another month (this one is in a gap)."