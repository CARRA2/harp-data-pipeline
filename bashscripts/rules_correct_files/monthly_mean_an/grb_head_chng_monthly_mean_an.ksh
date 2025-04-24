#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for monthly mean, analyses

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


## This is required for ndays_in_month
#module load pifsenv
YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}
maxday_month # gives MAXDAY, requires MM and YYYY to be set
NDAYS=$MAXDAY

IDAY=01
DDATE=${PERIOD}$IDAY
DTIME=0

RULES=grb_head_chng_monthly_mean_an_rules
RULED=${RULES}_${PERIOD}_${ORIGIN}

ENDYEAR=${PERIOD:0:4}
ENDMONTH=${PERIOD:4:2}
ENDDAY=$NDAYS
ENDHOUR=21
((LTR=NDAYS*24-3))   # range=end-start
#((LTR=NDAYS*24))

PATH_DATA=$MEANS_OUTPUT/$ORIGIN/$ENDYEAR/$ENDMONTH
echo "Changing headers of monthly of type an for $PERIOD of $ORIGIN in $PATH_DATA"

cp $RULES $RULED
sed -i "s/DDATE/$DDATE/" $RULED
sed -i "s/DTIME/$DTIME/" $RULED
sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
sed -i "s/ENDDAY/$ENDDAY/" $RULED
sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
sed -i "s/LTR/$LTR/" $RULED

for FILE in $(ls $PATH_DATA/monthly_mean_${ORIGIN}_an_*_${PERIOD}.grib2) ;do
echo $FILE
FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
grib_filter -o $FILB $RULED $FILE
done

echo "Removing temporary file $RULED"
#rm $RULED

