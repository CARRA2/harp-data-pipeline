#!/bin/bash
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra

# Count the number of fields in the output, generate a report

ml ecmwf-toolbox #eccodes and the like
ml eclib
source $HOME/bin/utils.sh #a few other functions I need below

#dictionary with expected values:
declare -A exp_an
declare -A exp_fc

#these are all instantaneous
exp_an[hl]=77 #7 params, 11 levels
exp_an[ml]=715 #11 params, 65 levels
exp_an[pl]=322 # 14 params, 23 levels
exp_an[sfc]=23 #22 params, 1 level
exp_an[sol]=4 #2 param, 2 levels

#instantaneous and accumlated
exp_fc[sfc_ins]=5 # 5 instantaneous params, 1 level
exp_fc[sfc_acc]=23 # 23 accumulated params at sfc level

if [[ -z $1 ]]; then
  echo "Please provide period and domain to process"
  echo "Example: 202106 no-ar-cw"
  echo "If no origin is given it will do both (no-ar-ce, no-ar-cw)"
  exit 1
else
  period=$1
  origin=$2
fi

setup_output()
{
  YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
  MM=$(substring $period 5 6)
  maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
  date_end=${period}$MAXDAY
  date_beg=${period}01
  WDIR=$SCRATCH/mars-pull/backlog/$origin/$YYYY/$MM
  FOUND=$WDIR/found.txt
  ERRORS=$WDIR/missing.txt
  REPORT=$WDIR/summary_${origin}_${period}.txt

  [ -f $FOUND ] && rm $FOUND
  echo "----------------------------------------------------------" > $FOUND
  echo "Summary of parameters for period: $period, stream: $origin" >> $FOUND
  echo "----------------------------------------------------------" >> $FOUND

  [ -f $ERRORS ] && rm $ERRORS
  echo "----------------------------------------------------------" > $ERRORS
  echo "Errors for period: $period, stream: $origin" >> $ERRORS
  echo "----------------------------------------------------------" >> $ERRORS

}
count_par_an()
{
ftype=an
for levtype in hl ml pl sfc sol; do
  EXP_COUNT=${exp_an[$levtype]}
  for date in $(seq -w $date_beg $date_end); do
    IN=$WDIR/daily_mean_${origin}_${ftype}_${levtype}_${date}.grib2
    #check number of fields:
    if [ -f $IN ]; then
      count=$(grib_count $IN)
      SHORT=$(basename $IN)
      echo "Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
   fi
 done
  if [ -f $IN ]; then
    IN=$WDIR/monthly_mean_${origin}_${ftype}_${levtype}_${period}.grib2
    SHORT=$(basename $IN)
    count=$(grib_count $IN)
    echo "Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
  else
      echo "ERROR: $SHORT not found!" >> $ERRORS
  fi
done
}

count_par_fc()
{
  ftype=fc
  levtype=sfc
  EXP_COUNT=${exp_fc[sfc_ins]}
  for date in $(seq -w $date_beg $date_end); do
    IN=$WDIR/daily_mean_${origin}_${ftype}_${levtype}_${date}.grib2
    #check number of fields:
    if [ -f $IN ]; then
      count=$(grib_count $IN)
      SHORT=$(basename $IN)
      echo "Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
   fi

  EXP_COUNT=${exp_fc[sfc_acc]}
    IN=$WDIR/daily_sum_${origin}_${ftype}_${levtype}_${date}.grib2
    #check number of fields:
    if [ -f $IN ]; then
      count=$(grib_count $IN)
      SHORT=$(basename $IN)
      echo "Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
   fi

  EXP_COUNT=${exp_fc[sfc_ins]}
  IN=$WDIR/monthly_mean_${origin}_${ftype}_${levtype}_${period}.grib2
  if [ -f $IN ]; then
    SHORT=$(basename $IN)
    count=$(grib_count $IN)
    echo "Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
  fi
 done
}

count_daily()
{
 for DD in $(seq -w 1 $MAXDAY); do
    FILE=$WDIR/daily_${output}_${origin}_${ftype}_${level}_${period}${DD}.grib2
    [ ! -f $FILE ] && echo "$FILE missing!"
 done
}

count_files()
{
 ftype=an
 output=mean
 for level in sfc pl sol sfc ml hl; do
   ndaily=$(ls -al $WDIR/daily_${output}_${origin}_${ftype}_${level}_*grib2 | wc -l)
   if [ $ndaily != $MAXDAY ] ; then
     echo "Daily mean files for $ftype $level are incomplete! See $REPORT for details" 
     echo "Daily mean files are incomplete!" >> $ERRORS
     echo "Expected: $MAXDAY" >> $ERRORS
     echo "Found: $ndaily" >> $ERRORS
     count_daily >> $ERRORS
   fi
 done
   ftype=fc
   level="sfc"
   output=sum
   ndaily=$(ls -al $WDIR/daily_${output}_${origin}_${ftype}_${level}_*grib2 | wc -l)
   if [ $ndaily != $MAXDAY ] ; then
     echo "Daily sum files are incomplete! See $REPORT for details"
     echo "Daily sum files incomplete!" >> $ERRORS
     echo "Expected: $MAXDAY" >> $ERRORS
     echo "Found: $ndaily" >> $ERRORS
     output="sum"
     count_daily >> $ERRORS
   fi
  
   output=mean
   ndaily=$(ls -al $WDIR/daily_${output}_${origin}_${ftype}_${level}_*grib2 | wc -l)
   if [ $ndaily != $MAXDAY ] ; then
     echo "Daily mean files for $ftype $level are incomplete! See $REPORT for details"
     echo "Daily mean files for $ftype $level are incomplete!" >> $ERRORS
     echo "Expected: $MAXDAY" >> $ERRORS
     echo "Found: $ndaily" >> $ERRORS
     count_daily >> $ERRORS
   fi
}

#if no origin given, do them both
if [ -z $origin ]; then
  echo "Doing both no-ar-ce and no-ar-cw"
  for origin in no-ar-ce no-ar-cw; do
    setup_output
    # ------------------------------------------------
    # Count the files to see if something is missing
    # ------------------------------------------------
    count_files
    # ----------------------------------------------
    # Count the fields on the files
    # ----------------------------------------------
    count_par_an
    count_par_fc
    ## merge two files in final report 
    cat $FOUND $ERRORS > $REPORT
    rm $FOUND
    rm $ERRORS
  done 
else
    echo "Doing both $origin"
    setup_output
    # ------------------------------------------------
    # Count the files to see if something is missing
    # ------------------------------------------------
    count_files
    # ----------------------------------------------
    # Count the fields on the files
    # ----------------------------------------------
    count_par_an
    count_par_fc
    ## merge two files in final report 
    cat $FOUND $ERRORS > $REPORT
    rm $FOUND
    rm $ERRORS
fi   
