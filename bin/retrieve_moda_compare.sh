#!/usr/bin/env bash
# retrieve_moda_compare.sh - retrieve the OFFICIAL archived monthly means for a
# period and compare them (VALUES) to what calc_means_clean.py produced.
#
# Generalises retrieve_moda_official.sh: works for type=an or type=fc, any params.
#
#   retrieve_moda_compare.sh PERIOD ORIGIN TYPE OUTDIR MEANSDIR [PARAM ...]
#       PERIOD    YYYYMM
#       ORIGIN    no-ar-cw | no-ar-ce
#       TYPE      an | fc
#       OUTDIR    where to write official.<type>.<param>.sfc.<period>.grib
#       MEANSDIR  dir holding our mon_mean.<type>.<param>.sfc.<period>.grib2
#       PARAM...  params to pull (default: a few plain sfc params)
#
# Prints, per param:
#   - whether the official mean exists (expect=1 passes), and
#   - grib_compare -c values : silent = our mean matches the archive's values.
#
# NOTE: the official stream is moda; the data in it is stream=moda,type=<TYPE>.

set -uo pipefail
PERIOD="${1:?PERIOD YYYYMM}"
ORIGIN="${2:?ORIGIN}"
TYPE="${3:?TYPE an|fc}"
OUTDIR="${4:?OUTDIR}"
MEANSDIR="${5:?MEANSDIR}"
shift 5
PARAMS=("$@")
[[ "$PERIOD" =~ ^[0-9]{6}$ ]] || { echo "PERIOD must be YYYYMM" >&2; exit 2; }
[[ "$TYPE" == an || "$TYPE" == fc ]] || { echo "TYPE must be an|fc" >&2; exit 2; }
if [ "${#PARAMS[@]}" -eq 0 ]; then
  PARAMS=(167 235 134 151)     # plain sfc params; override on the command line
fi
mkdir -p "$OUTDIR"
DATE="${PERIOD}01"

# First: what params does the official moda/<type> set actually contain?
echo "===== official moda ${TYPE} param set for ${PERIOD} ${ORIGIN} (cost) ====="
mars <<EOF
list,
    output   = cost,
    class    = rr,
    database = marser,
    date     = ${DATE},
    expver   = prod,
    levtype  = sfc,
    origin   = ${ORIGIN},
    stream   = moda,
    type     = ${TYPE}
EOF
echo

for P in "${PARAMS[@]}"; do
  TGT="$OUTDIR/official.${TYPE}.${P}.sfc.${PERIOD}.grib"
  OURS="$MEANSDIR/mon_mean.${TYPE}.${P}.sfc.${PERIOD}.grib2"
  echo "===== ${TYPE} param ${P} ====="
  if [ ! -f "$OURS" ]; then
    echo "  SKIP: our mean not found: $OURS"
    continue
  fi
  # retrieve the official mean (expect=1 aborts if this param is not an <type> product)
  if ! mars <<EOF
retrieve,
    class    = rr,
    database = marser,
    date     = ${DATE},
    expver   = prod,
    levtype  = sfc,
    origin   = ${ORIGIN},
    param    = ${P},
    stream   = moda,
    type     = ${TYPE},
    expect   = 1,
    target   = "${TGT}"
EOF
  then
    echo "  official ${TYPE} mean for param ${P} not available (not a ${TYPE} product?) -- skipping compare"
    continue
  fi
  echo "  --- grib_compare (values, tol 1e-6); silent = match ---"
  grib_compare -c values -P -R values=1e-6 "$OURS" "$TGT" \
    && echo "  VALUES MATCH" \
    || echo "  >>> VALUES DIFFER (see above) <<<"
done
