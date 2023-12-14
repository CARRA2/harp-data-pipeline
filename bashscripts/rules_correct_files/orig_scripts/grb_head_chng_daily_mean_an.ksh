#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for daily mean, analyses

set -evx

## This is required for grib_filter
#module load ecmwf-toolbox

DATE=20210701

RULES=grb_head_chng_daily_mean_an_rules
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

for FILE in $(ls daily_mean_no-ar-ce_an_*_${DATE}.grib) ;do
FILB=$(echo $FILE|sed -e "1s/.grib/_new.grib/")

grib_filter -o $FILB $RULED $FILE
done
