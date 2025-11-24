#!/bin/bash
if [ -z $ECFPROJ_LIB ]; then
source env.sh
else
source ${ECFPROJ_LIB}/bin/env.sh
fi

#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml ecmwf-toolbox

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

if [[ -z $1 ]]; then
  echo "Please provide period, domain, file type, level type, and parameter"
  echo "Example: 202106 no-ar-cw fc sfc_sum 228228"
  exit 1
else
  period=$1
  origin=$2
  type=$3
  levtype=$4
  param=$5
fi

echo "Processing: $period $origin $type $levtype param=$param"

YYYY=$(echo $period | awk '{print substr($1,1,4)}')
MM=$(echo $period | awk '{print substr($1,5,6)}')

WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM

if [ ! -d $WDIR ]; then
 echo "ERROR: data path $WDIR does not exist!"
 exit 1
fi

maxday_month
date_end=${period}$MAXDAY
date_beg=${period}01

do_monthly_fc_accum_single_param()
{
NDAYS=$MAXDAY
levtype=sfc
echo "Doing monthly means for accumulated $type parameter $param of type $levtype"
 input_files=()
 for date in $(seq -w $date_beg $date_end); do
   IN=$WDIR/daily_sum_${origin}_${type}_${levtype}_${date}.grib2
   if [ ! -f $IN ]; then
     echo "WARNING: data stream incomplete! Date $date is missing: $IN"
     echo "Ignoring $IN and carrying on for the moment"
     let NDAYS=$NDAYS-1
   else
     tmpfile=$WDIR/tmp_param_${param}_${date}.grib2
     cat > filter_param_${param}.txt << EOF
if ( param == $param )
{
  write "${tmpfile}";
}
EOF
     grib_filter filter_param_${param}.txt $IN
     if [ -f "$tmpfile" ]; then
       input_files+=("-i $tmpfile")
     else
       echo "WARNING: Parameter $param not found in $IN"
       let NDAYS=$NDAYS-1
     fi
   fi
 done
 
 OUT=$WDIR/monthly_mean_accum_${origin}_${type}_${levtype}_${period}_param_${param}.grib2
 if [[ $NDAYS -ge $MAXDAY_MMEANS ]]; then
   echo "Doing monthly means with $NDAYS out of $MAXDAY for parameter $param"
   $gmean -k date ${input_files[@]} -o $OUT -n $NDAYS
   exitcode=$?
   
   rm -f $WDIR/tmp_param_${param}_*.grib2
   rm -f filter_param_${param}.txt
   
   if [ $exitcode -ne 0 ]; then
     echo "ERROR: grib_mean failed for parameter $param"
     exit 1
   fi
 else
   echo "ERROR: FAILED on monthly means of accumulated parameter $param"
   echo "$NDAYS are available out of $MAXDAY, below minimum of $MAXDAY_MMEANS"
   rm -f $WDIR/tmp_param_${param}_*.grib2
   rm -f filter_param_${param}.txt
   exit 1
 fi
}

if [[ $levtype == sfc_sum ]] && [[ $type == fc ]]; then
  do_monthly_fc_accum_single_param
else
  echo "ERROR: This script only handles fc sfc_sum (accumulated) parameters"
  exit 1
fi
