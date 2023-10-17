#!/bin/bash
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra
# Count the number of fields in the output, generate a report

source ${ECFPROJ_LIB}/bin/env.sh #set some environment variables below

ml prgenv/amd  aocc/4.0.0
ml ecmwf-toolbox/2023.07.0.0
ml eclib
#ml ecmwf-toolbox
#ml prgenv/pgi #this gets me eclib
#ml eclib
#ml ecmwf-toolbox/2023.07.0.0
#this is now sourced in env.sh:
#source $HOME/bin/utils.sh #a few other functions I need below

declare -A exp_an
declare -A exp_fc

origin_allowed=(no-ar-ce no-ar-cw)
gen_dict()
{
# Generate dictionaries with the expected number of fields on each file
#dictionary with expected values:
NP=$(echo $CARRA_PAR_AN_HL | awk -F"/" '{print NF}') 
NF_HL=$(echo "$NP * $N_HL" | bc)

NP=$(echo $CARRA_PAR_AN_ML | awk -F"/" '{print NF}') 
NF_ML=$(echo "$NP * $N_ML" | bc)

NP=$(echo $CARRA_PAR_AN_PL | awk -F"/" '{print NF}') 
NF_PL=$(echo "$NP * $N_PL" | bc)

NF_SFC=$(echo $CARRA_PAR_AN_SFC | awk -F"/" '{print NF}') 

NP=$(echo $CARRA_PAR_AN_SOL | awk -F"/" '{print NF}') 
NF_SOL=$(echo "$NP * $N_SOL" | bc)

#these are all instantaneous, an type
exp_an[hl]=$NF_HL
exp_an[ml]=$NF_ML
exp_an[pl]=$NF_PL
exp_an[sfc]=$NF_SFC
exp_an[sol]=$NF_SOL

#instantaneous and accumulated, fc type
exp_fc[sfc_ins_mm]=$(echo $CARRA_PAR_FC_SFC_MM | awk -F"/" '{print NF}')
exp_fc[sfc_ins]=$(echo $CARRA_PAR_FC_SFC_IN | awk -F"/" '{print NF}')
exp_fc[sfc_acc]=$(echo $CARRA_PAR_FC_ACC | awk -F"/" '{print NF}')

for lev in hl ml pl sfc sol; do
  echo "Expected number of inst. $lev fields in an files: ${exp_an[$lev]}"
done
echo "Expected number of inst. sfc fields in fc files: ${exp_fc[sfc_ins]}"
echo "Expected number of inst. sfc fields in fc files, minmax: ${exp_fc[sfc_ins_mm]}"
echo "Expected number of accum. sfc fields in fc files: ${exp_fc[sfc_acc]}"
}


if [[ -z $1 ]]; then
  echo "Please provide period and, optionally, domain to process"
  echo "Example: 202106 no-ar-cw"
  echo "If no origin is given it will do both (no-ar-ce, no-ar-cw)"
  exit 1
else
  period=$1
  origin=$2
fi

# Count all the expected fields based on the variables found in env.sh
gen_dict

setup_output()
{
  #This fucking lib not working anymore after they changed loading libs
  #YYYY=$(substring $period 1 4) #substring is part ot the eclib tools
  #MM=$(substring $period 5 6)
  YYYY=$(echo $period | awk '{print substr($1,1,4)}')
  MM=$(echo $period | awk '{print substr($1,5,6)}')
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
count_fields_an()
{
# Counts fields in daily and monthly means. Type an 
ftype=an
echo "----------------------------------------------------------------------------" >> $FOUND
for levtype in hl ml pl sfc sol; do
echo ">>>>>>>>>>>>> LEVEL TYPE $levtype FOR AN FILES <<<<<<<<<<<<<<<<" >> $FOUND
  EXP_COUNT=${exp_an[$levtype]}
  for date in $(seq -w $date_beg $date_end); do
    IN=$WDIR/daily_mean_${origin}_${ftype}_${levtype}_${date}.grib2
    #check number of fields:
    if [ -f $IN ]; then
      count=$(grib_count $IN)
      SHORT=$(basename $IN)
      echo "DAILY -- Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
      [ $count != $EXP_COUNT ] && echo "Different number of fields found in $SHORT: $count (expected: $EXP_COUNT)" >> $ERRORS
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
   fi
 done
  if [ -f $IN ]; then
    IN=$WDIR/monthly_mean_${origin}_${ftype}_${levtype}_${period}.grib2
    SHORT=$(basename $IN)
    count=$(grib_count $IN)
    echo "MONTHLY -- Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
    [ $count != $EXP_COUNT ] && echo "Different number of fields found in $SHORT: $count (expected: $EXP_COUNT)" >> $ERRORS
  else
      echo "ERROR: $SHORT not found!" >> $ERRORS
  fi
done
echo "----------------------------------------------------------------------------" >> $FOUND
}

count_fields_fc()
{
  ftype=fc
  levtype=sfc
  # DAILY
  echo "----------------------------------------------------------------------------" >> $FOUND
  echo ">>>>>>>>>>>>> LEVEL TYPE $levtype FOR FC FILES <<<<<<<<<<<<<<<<" >> $FOUND

  EXP_COUNT=${exp_fc[sfc_ins]}
  for date in $(seq -w $date_beg $date_end); do
    IN=$WDIR/daily_mean_${origin}_${ftype}_${levtype}_${date}.grib2
    #check number of fields:
    if [[ -f $IN ]]; then
      count=$(grib_count $IN)
      SHORT=$(basename $IN)
      echo "DAILY -- Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
      [ $count != $EXP_COUNT ] && echo "Different number of fields found in $SHORT: $count (expected: $EXP_COUNT)" >> $ERRORS
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
   fi
  done

  EXP_COUNT=${exp_fc[sfc_ins_mm]}
  for date in $(seq -w $date_beg $date_end); do
    IN=$WDIR/daily_minmax_${origin}_${ftype}_${levtype}_${date}.grib2
    #check number of fields:
    if [[ -f $IN ]]; then
      count=$(grib_count $IN)
      SHORT=$(basename $IN)
      echo "DAILY -- Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
      [ $count != $EXP_COUNT ] && echo "Different number of fields found in $SHORT: $count (expected: $EXP_COUNT)" >> $ERRORS
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
   fi
  done

    EXP_COUNT=${exp_fc[sfc_acc]}
  for date in $(seq -w $date_beg $date_end); do
    IN=$WDIR/daily_sum_${origin}_${ftype}_${levtype}_${date}.grib2
    #check number of fields:
    if [ -f $IN ]; then
      count=$(grib_count $IN)
      SHORT=$(basename $IN)
      echo "DAILY -- Final count in $SHORT: $count (expected: $EXP_COUNT)" >> $FOUND
      [ $count != $EXP_COUNT ] && echo "Different number of fields found in $SHORT: $count (expected: $EXP_COUNT)" >> $ERRORS
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
   fi
   done

  # MONTHLY
  EXP_COUNT1=${exp_fc[sfc_ins]}
  EXP_COUNT2=${exp_fc[sfc_ins_mm]}
  IN1=$WDIR/monthly_mean_${origin}_${ftype}_${levtype}_${period}.grib2
  IN2=$WDIR/monthly_minmax_${origin}_${ftype}_${levtype}_${period}.grib2
  if [ -f $IN ]; then
    SHORT1=$(basename $IN1)
    SHORT2=$(basename $IN2)
    count1=$(grib_count $IN1)
    count2=$(grib_count $IN2)
    count=$(echo "$count1 + $count2" | bc)
    echo "MONTHLY -- Final count in $SHORT1: $count1 (expected: $EXP_COUNT1)" >> $FOUND
    echo "MONTHLY -- Final count in $SHORT2: $count2 (expected: $EXP_COUNT2)" >> $FOUND
    [ $count1 != $EXP_COUNT1 ] && echo "Different number of fields found in $SHORT1: $count1 (expected: $EXP_COUNT1)" >> $ERRORS
    [ $count2 != $EXP_COUNT2 ] && echo "Different number of fields found in $SHORT2: $count2 (expected: $EXP_COUNT2)" >> $ERRORS
   else
      echo "ERROR: $SHORT not found!" >> $ERRORS
  fi
  echo "----------------------------------------------------------------------------" >> $FOUND
}

check_daily_files()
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
     echo "Daily mean files are incomplete!: $ndaily (expected: $MAXDAY)" >> $ERRORS
     #echo "Expected: $MAXDAY" >> $ERRORS
     #echo "Found: $ndaily" >> $ERRORS
     check_daily_files >> $ERRORS
   fi
 done
   ftype=fc
   level="sfc"
   output=sum
   ndaily=$(ls -al $WDIR/daily_${output}_${origin}_${ftype}_${level}_*grib2 | wc -l)
   if [ $ndaily != $MAXDAY ] ; then
     echo "Daily sum files are incomplete! See $REPORT for details"
     echo "Daily sum files incomplete!: $ndaily (expected: $MAXDAY)" >> $ERRORS
     #echo "Expected: $MAXDAY" >> $ERRORS
     #echo "Found: $ndaily" >> $ERRORS
     output="sum"
     check_daily_files >> $ERRORS
   fi
  
   output=mean
   ndaily=$(ls -al $WDIR/daily_${output}_${origin}_${ftype}_${level}_*grib2 | wc -l)
   if [ $ndaily != $MAXDAY ] ; then
     echo "Daily mean files for $ftype $level are incomplete! See $REPORT for details"
     echo "Daily mean files for $ftype $level are incomplete!: $ndaily (expected: $MAXDAY)" >> $ERRORS
     #echo "Expected: $MAXDAY" >> $ERRORS
     #echo "Found: $ndaily" >> $ERRORS
     check_daily_files >> $ERRORS
   fi
}

gen_summary()
{
#if no origin given, do them both
if [ -z $origin ]; then
  echo "Doing summary for both no-ar-ce and no-ar-cw"
  for origin in no-ar-ce no-ar-cw; do
    setup_output
    # ------------------------------------------------
    # Count the files to see if something is missing
    # ------------------------------------------------
    count_files
    # ----------------------------------------------
    # Count the fields on the files (ie, parameters per level and type)
    # ----------------------------------------------
    count_fields_an
    count_fields_fc
    ## merge two files in final report 
    cat $FOUND $ERRORS > $REPORT
    rm $FOUND
    rm $ERRORS
  done 
else
    echo "Doing summary only for $origin"
    setup_output
    # ------------------------------------------------
    # Count the files to see if something is missing
    # ------------------------------------------------
    count_files
    # ----------------------------------------------
    # Count the fields on the files (ie, parameters per level and type)
    # ----------------------------------------------
    count_fields_an
    count_fields_fc
    ## merge two files in final report 
    cat $FOUND $ERRORS > $REPORT
    rm $FOUND
    rm $ERRORS
fi   
}

print_errors()
{
  #for ORIGIN in no-ar-ce no-ar-cw; do
    #YYYY=$(substring $period 1 4) #substring is part ot the eclib tools
    #MM=$(substring $period 5 6)
    YYYY=$(echo $period | awk '{print substr($1,1,4)}')
    MM=$(echo $period | awk '{print substr($1,5,6)}')
    #echo "YYYY from print_errors: $YYYY"
    #echo "MM from print_errors: $MM"
    #maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
    #date_end=${period}$MAXDAY
    #date_beg=${period}01
    WDIR=$SCRATCH/mars-pull/backlog/$ORIGIN/$YYYY/$MM
    REPORT=$WDIR/summary_${ORIGIN}_${period}.txt
    if [ -z $NO_PRINT ]; then
    echo "-----------------------------------------------------"
    grep "Errors for period" $REPORT
    awk '/Errors for period:/{y=1;next}y' $REPORT
    echo "-----------------------------------------------------"
    fi
  #done

}

if [ -z $origin ]; then
  echo "Doing summary"
  gen_summary
elif [[ $origin == "plot" ]] ; then
  echo "Printing the errors section for both domains and $period"
  if [ ${#period} == 4 ]; then
    echo "period is a year: $period"
    year=$period
  fi
  ml conda
  conda activate glat
  for ORIGIN in no-ar-ce no-ar-cw; do
      process_files=()
      for mm in $(seq -w 1 12); do
        period=${year}${mm}
        NO_PRINT=1
        print_errors 
        process_files+=( $REPORT)
      done
      #echo ${process_files[@]}
      STRING=${process_files[@]}
      JOIN=${STRING// /,} 
      #echo $JOIN
      ./parse_errors.py $JOIN
      #IFS="$SAVE_IFS"
  done
else 
  [[ ${origin_allowed[@]} =~ $origin ]] && gen_summary
fi
