#!/bin/bash
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra

# 
# Wrapper script to amend CARRA GRIB headers with grib_filter for daily mean, analyses.
## Usage in functions below: grib_filter -o output_file.grib rules_script input_file.grib

#The rules are defined in these 3 files (so far). They are templates and some dates will be changed
# and dumped to a file with _temp suffix
RULES_MINMAX=grb_head_chng_daily_minmax_fc_rules
RULES_AN=grb_head_chng_daily_mean_an_rules
RULES_SUM=grb_head_chng_daily_sum_fc_rules


ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years

source $HOME/bin/utils.sh #a few other functions I need below

# Set the codes
avail_types=(sum an minmax)
if [[ -z $1 ]] && [[ -z $2 ]] && [[ -z $3 ]]; then
  echo "Please provide period, domain and file type to process"
  echo "Example: 202106 no-ar-cw sum"
  echo "avail types: ${avail_types[@]} "
  exit 1
else
  period=$1
  origin=$2
  ftype=$3
fi

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
WDIR=$SCRATCH/mars-pull/backlog/$origin/$YYYY/$MM 

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01


change_codes_minmax()
{

  ## This is required for newdate
  module load obstat
  
  DATE=$date
  
  RULES=$RULES_MINMAX
  RULED=${RULES}_temp
  
  ITIME=00
  IDATETIME=${DATE}${ITIME}
  JDATETIME=$( newdate $IDATETIME 24 )
  
  ENDYEAR=${JDATETIME:0:4}
  ENDMONTH=${JDATETIME:4:2}
  ENDDAY=${JDATETIME:6:2}
  ENDHOUR=${JDATETIME:8:2}
  
  cp $RULES $RULED
  sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
  sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
  sed -i "s/ENDDAY/$ENDDAY/" $RULED
  sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
  
  FILE=$WDIR/daily_mean_no-ar-cw_fc_sfc_${DATE}.grib2
  FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
  
  grib_filter -o $FILB $RULED $FILE
}

change_codes_an()
{

    DATE=$date
    
    RULES=$RULES_AN
    RULED=${RULES}_temp
    
    ENDYEAR=${DATE:0:4}
    ENDMONTH=${DATE:4:2}
    ENDDAY=${DATE:6:2}
    ENDHOUR=21
    
    cp $RULES $RULED
    sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
    sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
    sed -i "s/ENDDAY/$ENDDAY/" $RULED
    sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
    
    for FILE in $(ls $WDIR/daily_mean_no-ar-ce_an_*_${DATE}.grib2) ;do
      FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
      grib_filter -o $FILB $RULED $FILE
    done
}

change_codes_sum_fc()
{
    ## This is required for newdate
    module load obstat
    
    DATE=$date
    
    RULES=$RULES_SUM
    RULED=${RULES}_temp
    
    ITIME=00
    IDATETIME=${DATE}${ITIME}
    JDATETIME=$( newdate $IDATETIME 24 )
    
    ENDYEAR=${JDATETIME:0:4}
    ENDMONTH=${JDATETIME:4:2}
    ENDDAY=${JDATETIME:6:2}
    ENDHOUR=${JDATETIME:8:2}
    
    cp $RULES $RULED
    sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
    sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
    sed -i "s/ENDDAY/$ENDDAY/" $RULED
    sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
    FILE=$WDIR/daily_sum_no-ar-ce_fc_sfc_${DATE}.grib2
    FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
    grib_filter -o $FILB $RULED $FILE

}

check=$(echo ${avail_types[@]} | grep $ftype)
if [ $? == 1 ]; then
  echo "$ftype not available"
fi

for date in $(seq -w $date_beg $date_end); do
   # this gives the same as time, but with less data
   start_time=$(date +%s.%3N)
   [ $ftype == sum ] && change_codes_sum_fc
   [ $ftype == an ] && change_codes_an
   [ $ftype == minmax ] && change_codes_minmax
   end_time=$(date +%s.%3N)
   elapsed=$(echo "scale=3; $end_time - $start_time" | bc)
   echo "Elapsed time: $elapsed for $ftype"
done

