#!/usr/bin/env bash

# Change headers for a single parameter
# This script changes headers for daily and monthly files of a single parameter

source env.sh
source load_eccodes.sh

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=2:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml eclib

if [ -z $1 ]; then
  echo "Please provide 3 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  echo "parameter code"
  exit 1
else
  PERIOD=$1
  ORIGIN=$2
  PARAM=$3
fi

echo "Changing headers for parameter $PARAM for period $PERIOD and origin $ORIGIN"

YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}
WRK=$MEANS_OUTPUT/$ORIGIN/$YYYY/$MM
HEAD_SCR=/perm/nhx/CARRA_means/carra_means/bashscripts/rules_correct_files

change_daily_sums_param() {
  echo "Changing daily sum headers for param $PARAM"
  cd $HEAD_SCR/daily_sum_fc
  
  RULES=grb_head_chng_daily_sum_fc_rules
  RULED=${RULES}_temp_${PARAM}
  
  maxday_month
  date_beg=${PERIOD}01
  date_end=${PERIOD}$MAXDAY
  
  ITIME=00
  for DATE in $(seq -w $date_beg $date_end); do
    echo "Processing $DATE for param $PARAM"
    IDATETIME=${DATE}${ITIME}
    JDATETIME=$( newdate $IDATETIME -12 )
    DDATE=${JDATETIME:0:8}
    DTIME=${JDATETIME:8:2}00
    JDATETIME=$( newdate $IDATETIME 24 )
    
    ENDYEAR=${JDATETIME:0:4}
    ENDMONTH=${JDATETIME:4:2}
    ENDDAY=${JDATETIME:6:2}
    ENDHOUR=${JDATETIME:8:2}
    
    cp $RULES $RULED
    sed -i "s/DDATE/$DDATE/" $RULED
    sed -i "s/DTIME/$DTIME/" $RULED
    sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
    sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
    sed -i "s/ENDDAY/$ENDDAY/" $RULED
    sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
    
    FILE=$WRK/daily_sum_${ORIGIN}_fc_sfc_${DATE}_param_${PARAM}.grib2
    if [ -f "$FILE" ]; then
      FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
      grib_filter -o $FILB $RULED $FILE
    else
      echo "WARNING: File $FILE not found, skipping"
    fi
  done
  
  rm -f $RULED
  cd -
}

change_monthly_sums_param() {
  echo "Changing monthly sum headers for param $PARAM"
  cd $HEAD_SCR/monthly_daysum_fc
  
  RULES=grb_head_chng_monthly_daysum_fc_rules
  RULED=${RULES}_temp_${PARAM}
  
  DATE=${PERIOD}01
  ITIME=00
  IDATETIME=${DATE}${ITIME}
  JDATETIME=$( newdate $IDATETIME -12 )
  DDATE=${JDATETIME:0:8}
  DTIME=${JDATETIME:8:2}00
  
  maxday_month
  JDATETIME=$( newdate ${PERIOD}${MAXDAY}${ITIME} 24 )
  ENDYEAR=${JDATETIME:0:4}
  ENDMONTH=${JDATETIME:4:2}
  ENDDAY=${JDATETIME:6:2}
  ENDHOUR=${JDATETIME:8:2}
  
  cp $RULES $RULED
  sed -i "s/DDATE/$DDATE/" $RULED
  sed -i "s/DTIME/$DTIME/" $RULED
  sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
  sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
  sed -i "s/ENDDAY/$ENDDAY/" $RULED
  sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
  
  FILE=$WRK/monthly_mean_accum_${ORIGIN}_fc_sfc_${PERIOD}_param_${PARAM}.grib2
  if [ -f "$FILE" ]; then
    FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
    grib_filter -o $FILB $RULED $FILE
  else
    echo "WARNING: File $FILE not found, skipping"
  fi
  
  rm -f $RULED
  cd -
}

# Execute header change functions
echo "Starting header changes for parameter $PARAM"
change_daily_sums_param
change_monthly_sums_param
echo "Header changes completed for parameter $PARAM"
