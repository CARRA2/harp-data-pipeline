#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for daily minmax, forecasts

set -evx

## This is required for grib_filter
#module load ecmwf-toolbox

## This is required for newdate
module load obstat

DATE=20220201

RULES=grb_head_chng_daily_minmax_fc_rules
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

FILE=daily_mean_no-ar-cw_fc_sfc_${DATE}.grib
FILB=$(echo $FILE|sed -e "1s/.grib/_new.grib/")

grib_filter -o $FILB $RULED $FILE
