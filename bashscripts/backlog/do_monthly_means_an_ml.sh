#!/bin/bash
#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra

# BACKLOG for the monthly means, only for ML levels
# This script takes all the days and calculates the monthly mean for ML levels
# The files are merged in one per day for all daily ML parameters
# and one monthly file per period at the end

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
WDIR=$SCRATCH/mars-pull/backlog/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR #final results
MLDIR=$SCRATCH/mars-pull/backlog/$origin/$YYYY/$MM/ML ; [[ ! -d $MLDIR ]] && mkdir -p $MLDIR #just temporary


maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01
type=an

#############################################
#monthly mean for instantaneous parameters
#############################################
levtype=ml
month_means=() # to concatenate monthly means in one file at the end
for param in 75 76 130 131 132 133 246 247 260028 260155 260257; do
 input_files=() # to feed the gmean command
 counts_files=() # just to check number of fields in each file
 for date in $(seq -w $date_beg $date_end); do
   IN=$MLDIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}_insta.grib
   day_means+=($IN)
   if [ ! -f $IN ]; then
     echo "ERROR: data stream incomplete! Date $date is missing: $IN"
     exit 1     
   fi
   input_files+=("-i $IN") # this creates the whole string for the gmean command
   counts_files+=($(grib_count $IN))
 done
 OUT=$MLDIR/monthly_mean_${origin}_${type}_${param}_${levtype}_$period.grib
 $gmean -k date ${input_files[@]} -o $OUT  -n $MAXDAY
 chmod 755 $OUT
 month_means+=($OUT) # saving to concatenate at the end
 #check number of fields:
 final_count=$(grib_count $OUT)
 echo "Final count of parameters in $OUT: $final_count"
 echo "Number of parameters in all $levtype files: ${counts_files[@]}"
done

# merge monthly means for all parameters in one file
cat ${month_means[@]} > $WDIR/monthly_mean_${origin}_${type}_${levtype}_${period}_insta.grib
# merge daily means for all parameters in one file
day_means=() # to concat day means
 for date in $(seq -w $date_beg $date_end); do
  for param in 75 76 130 131 132 133 246 247 260028 260155 260257; do
   IN=$MLDIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}_insta.grib
   day_means+=($IN)
  done
  cat ${day_means[@]} > $WDIR/daily_mean_${origin}_${type}_${levtype}_${date}_insta.grib
 done 

#remove the temporary directory where I split the parameters for ML levels
rm -rf $MLDIR
