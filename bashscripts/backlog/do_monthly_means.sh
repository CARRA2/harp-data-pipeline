#!/bin/bash
#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra

# BACKLOG for the monthly means
# This script takes all the days and calculates the monthly mean for all level types

ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
source $HOME/bin/utils.sh #a few other functions I need below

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
WDIR=$SCRATCH/mars-pull/backlog/$origin/$YYYY/$MM 
if [ ! -d $WDIR ]; then
 echo "ERROR: data path $WDIR does not exist!"
 exit 1
fi
maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01
type=an

#############################################
#monthly mean for instantaneous parameters
#############################################
#for levtype in hl ml pl sfc sol; do
for levtype in ml; do
 input_files=()
 counts_files=()
 for date in $(seq -w $date_beg $date_end); do
   IN=$WDIR/${origin}_${type}_${levtype}_${date}_insta.grib.daily_mean
   if [ ! -f $IN ]; then
     echo "ERROR: data stream incomplete! Date $date is missing: $IN"
     exit 1     
   fi
   input_files+=("-i $IN") # this creates the whole string for all the input files
   counts_files+=($(grib_count $IN))
 done
 #echo "Command to execute for $levtype levels: $gmean -k date ${input_files[@]} -o $WDIR/monthly_daily_mean_$period.grib2  -n $MAXDAY"
 OUT=$WDIR/monthly_mean_${origin}_${type}_${levtype}_$period.grib
 $gmean -k date ${input_files[@]} -o $OUT  -n $MAXDAY
 #check number of fields:
 final_count=$(grib_count $OUT)
 echo "Final count of parameters in $OUT: $final_count"
 echo "Number of parameters in all $levtype files: ${counts_files[@]}"
done
