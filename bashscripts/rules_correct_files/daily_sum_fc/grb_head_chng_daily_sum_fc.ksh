#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for daily sum, forecasts

#set -evx

source ./env.sh
source ./load_eccodes.sh

## This is required for grib_filter
#module load ecmwf-toolbox
#module unload ecmwf-toolbox
#export PATH=/perm/marm/eccodes_2.33.1/bin:$PATH
#export ECCODES_DIR=/perm/marm/eccodes_2.33.1
#module load ecmwf-toolbox/2024.02.0.0
ml eclib

if [ -z $1 ]; then
  echo "Please privide 2 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  exit
else
  PERIOD=$1
  ORIGIN=$2
fi

YYYY=$(substring $PERIOD 1 4) #substring is parf ot the eclib tools
MM=$(substring $PERIOD 5 6)
maxday_month # gives MAXDAY, requires MM and YYYY to be set
date_beg=${PERIOD}01
date_end=${PERIOD}${MAXDAY}
ENDYEAR=${date_beg:0:4}
ENDMONTH=${date_beg:4:2}
PATH_DATA=$MEANS_OUTPUT/$ORIGIN/$ENDYEAR/$ENDMONTH
echo "Changing headers of daily fc/sum for $PERIOD of $ORIGIN in $PATH_DATA"


## This is required for newdate
#module load obstat

RULES=grb_head_chng_daily_sum_fc_rules
RULED=${RULES}_temp

ITIME=00
for DATE in $(seq -w $date_beg $date_end); do
  echo "Processing $DATE"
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

  for FILE in $(ls $PATH_DATA/daily_sum_${ORIGIN}_fc_sfc_${DATE}.grib2); do
    FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
    grib_filter -o $FILB $RULED $FILE
  done #FILE
done #DATE

echo "Removing temporary file $RULED"
rm $RULED

