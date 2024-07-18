#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for monthly daysum, forecasts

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

YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}
maxday_month # gives MAXDAY, requires MM and YYYY to be set
NDAYS=$MAXDAY
PATH_DATA=$MEANS_OUTPUT/$ORIGIN/$YYYY/$MM

RULES=grb_head_chng_monthly_daysum_fc_rules
RULED=${RULES}_${PERIOD}_${ORIGIN}

ITIME=00
IDAY=01
IDATETIME=${PERIOD}${IDAY}${ITIME}
JDATETIME=$( newdate $IDATETIME -12 )
DDATE=${JDATETIME:0:8}
DTIME=${JDATETIME:8:2}00

IDATETIME=${PERIOD}${NDAYS}${ITIME}
JDATETIME=$( newdate $IDATETIME 24 )
ENDYEAR=${JDATETIME:0:4}
ENDMONTH=${JDATETIME:4:2}
ENDDAY=${JDATETIME:6:2}
ENDHOUR=${JDATETIME:8:2}
((LTRM=(NDAYS-1)*24))     # range=end-start
#((LTRM=NDAYS*24))

cp $RULES $RULED
sed -i "s/DDATE/$DDATE/" $RULED
sed -i "s/DTIME/$DTIME/" $RULED
sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
sed -i "s/ENDDAY/$ENDDAY/" $RULED
sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
sed -i "s/LTRM/$LTRM/" $RULED

FILE=$PATH_DATA/monthly_mean_accum_${ORIGIN}_fc_sfc_${PERIOD}.grib2
FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
echo "Changing headers of monthly of dailysums for $PERIOD of $ORIGIN in $FILE"
grib_filter -o $FILB $RULED $FILE

echo "Removing temporary file $RULED"
rm $RULED

