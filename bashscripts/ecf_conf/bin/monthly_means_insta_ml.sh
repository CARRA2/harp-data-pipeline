#!/bin/bash
#source ${ECFPROJ_LIB}/bin/env.sh #set some environment variables below
if [ -z $ECFPROJ_LIB ]; then
source env.sh
else
source ${ECFPROJ_LIB}/bin/env.sh #set some environment variables below
fi


#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS


# BACKLOG for the monthly means, only for ML levels
# This script takes all the days and calculates the monthly mean for ML levels
# The files are merged in one per day for all daily ML parameters
# and one monthly file per period at the end
NF_EXP=715 #expected number of fields in monthly or daily file
ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
#source $HOME/bin/utils.sh #a few other functions I need below

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

if [[ -z $1 ]]; then
  echo "Please provide period and domain to process"
  echo "Example: 202106 no-ar-cw"
  exit 1
else
  period=$1
  origin=$2
fi

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR #final results
MLDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/ML 

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01
type=an
levtype=ml

#############################################
#monthly mean for instantaneous parameters
#############################################
calc_monthly_means()
{

for param in 75 76 130 131 132 133 246 247 260028 260155 260257; do
 NDAYS=$MAXDAY #use to update missing days below
 input_files=() # to feed the gmean command
 counts_files=() # just to check number of fields in each file
 for date in $(seq -w $date_beg $date_end); do
   IN=$MLDIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}.grib2
   if [ ! -f $IN ]; then
     echo "WARNINg: data stream incomplete! Date $date is missing: $IN"
     echo "Ignoring $IN and carrying on for the moment"
     let NDAYS=$NDAYS-1
   else
   input_files+=("-i $IN") # this creates the whole string for the gmean command
   counts_files+=($(grib_count $IN))
   fi
 done
 OUT=$MLDIR/monthly_mean_${origin}_${type}_${param}_${levtype}_$period.grib2
 if [[ $NDAYS -ge $MAXDAY_MMEANS ]]; then
 echo "Doing monthly means for $param using $NDAYS days"
 $gmean -k date ${input_files[@]} -o $OUT  -n $NDAYS #$MAXDAY
 else
   echo "ERROR: FAILED on monthly means of fc variables"
   echo "$NDAYS are available out of $MAXDAY, below minimum of $MAXDAY_MMEANS"
   exit 1
 fi
 chmod 755 $OUT
 #check number of fields:
 final_count=$(grib_count $OUT)
 echo "Final count of parameters in $OUT: $final_count"
 echo "Number of parameters in all $levtype files: ${counts_files[@]}"
done
}

merge_files_monthly()
{
# merge monthly means for all parameters in one file
# also merge the daily means in one file
month_means=() # to concatenate monthly means in one file at the end
for param in 75 76 130 131 132 133 246 247 260028 260155 260257; do
 OUT=$MLDIR/monthly_mean_${origin}_${type}_${param}_${levtype}_$period.grib2
 month_means+=($OUT) # saving to concatenate at the end
done
MM=$WDIR/monthly_mean_${origin}_${type}_${levtype}_${period}.grib2
echo "Merging the monthly means in one file for ML levels: $MM"
cat ${month_means[@]} > $MM
FCOUNT=$(grib_count $MM)
echo "Final count of fields: $FCOUNT (expected: $NF_EXP)"
}

merge_files_daily()
{
# merge daily means for all parameters in one file
 for date in $(seq -w $date_beg $date_end); do
  day_means=() # to concat day means
  for param in 75 76 130 131 132 133 246 247 260028 260155 260257; do
   IN=$MLDIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}.grib2
   if [ ! -f $IN ]; then
   echo "WARNING: not including $IN in daily mean merge"
   else
   day_means+=($IN)
   fi
  done
  MD=$WDIR/daily_mean_${origin}_${type}_${levtype}_${date}.grib2
  if [[ ${#day_means[@]} != 0 ]]; then

  echo "Merging the daily means for $date in one file for ML levels: $DM"
  cat ${day_means[@]} > $MD
  FCOUNT=$(grib_count $MD)
  echo "Final count of fields: $FCOUNT (expected: $NF_EXP)"
  else
   echo "Daily means array empty, not merging"
  fi
 done 

#remove the temporary directory where I split the parameters for ML levels
echo "Not removing files for the moment"
#rm -rf $MLDIR

}

#calculate the monthly means on each separate file:
calc_monthly_means

#merge all monthly means in one file. Merge all daily means on one file per day
merge_files_monthly
merge_files_daily

