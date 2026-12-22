#!/usr/bin/env bash
if [ -z "${1:-}" ]; then
 echo "This script acts only on monthly means file of type sfc"
 echo "It will only select the parameter total precipitation"
 echo "and set any negative minimum value to zero"
 echo "Minimum argument is the period in format YYYYMM"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 echo "Example: ./correct_tp_values.sh 202301 no-ar-cw [1:IHL 1:IPL 1:ISL 1:ISF 1:IML 1:IAC]"
 echo "If domain not provided, it will do both domains!"
 exit 1
else
 PERIOD=$1
 DOM=${2:-}
fi
if [ "$#" -ge 2 ]; then
  shift 2
else
  shift
fi
if [ "$#" -gt 0 ]; then
  if [ "$#" -ne 2 ] || [ "$1" != "--output-dir" ] || [[ "$2" != /* ]]; then
    echo "ERROR: expected --output-dir with an absolute directory" >&2
    exit 1
  fi
  explicit_output=$2
  readonly explicit_output
  module load ecmwf-toolbox python3 || { echo "ERROR: Could not load runtime modules" >&2; exit 1; }
  MEANS_OUTPUT=$explicit_output
else
  if [ -f ./env.sh ]; then
    source ./env.sh
  else
    source "$ECFPROJ_LIB/share/config/config.aa"
  fi
  ml conda
  conda activate glat || { echo "ERROR: Could not activate glat environment" >&2; exit 1; }

fi

export JOB_NAME_DMEANS=$PERIOD
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS
#SBATCH --job-name=$JOB_NAME_DMEANS


YYYY=$(echo $PERIOD | awk '{print substr($1,1,4)}')
MM=$(echo $PERIOD | awk '{print substr($1,5,6)}')

check_min()
{
  for DOM in no-ar-ce no-ar-cw; do
    echo "Doing $DOM"
    for F in $MEANS_OUTPUT/$DOM/$YYYY/$MM/monthly_mean_accum_${DOM}_fc_sfc_$PERIOD.grib2; do
      if [ ! -f $F ] ; then
        echo "$F missing!"
        exit 1
      else
      echo "minimum value for tp in $F"
      grib_get -F "%.6f" -p minimum -w shortName=tp $F
      fi
    done
  done
}

set_min_to_zero()
{
if [ -z "$DOM" ]; then
   echo "provide domain (ie, no-ar-pa)"
   exit 1
else
    echo "Doing $DOM"
    for F in "$MEANS_OUTPUT/$DOM/$YYYY/$MM/SUMS/monthly_mean_accum_${DOM}_fc_sfc_${PERIOD}_228228.grib2"; do
      if [ ! -f "$F" ] ; then
        echo "$F missing!"
        echo "Note in this case field is expected to be on separate file"
        exit 1
      fi
      OUT=${F%.grib2}_corr.grib2
      python3 "$(dirname "${BASH_SOURCE[0]}")/set_tp_to_zero.py" "$F" "$OUT" "$DOM" "$PERIOD" \
        || { echo "ERROR: Failed to correct $F" >&2; exit 1; }
      echo "Checking min value of tp after correction"
      grib_get -F "%.6f" -p minimum -w shortName=tp "$OUT" || exit 1
      #replace original file
      mv "$OUT" "$F" || exit 1
    done
fi
}

set_min_to_zero
