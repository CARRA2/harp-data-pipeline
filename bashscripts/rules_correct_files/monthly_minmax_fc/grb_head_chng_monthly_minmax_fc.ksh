#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for monthly minmax, forecasts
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

IDAY=01
DDATE=${PERIOD}${IDAY}
DTIME=0

PATH_DATA=$MEANS_OUTPUT/$ORIGIN/$YYYY/$MM

RULES=grb_head_chng_monthly_minmax_fc_rules
RULES_49=grb_head_chng_monthly_minmax_fc_rules_49

RULED=${RULES}_${PERIOD}_${ORIGIN}
RULED_49=${RULES_49}_${PERIOD}_${ORIGIN}

ITIME=00
IDATETIME=${PERIOD}${NDAYS}${ITIME}
JDATETIME=$( newdate $IDATETIME 24 )

ENDYEAR=${JDATETIME:0:4}
ENDMONTH=${JDATETIME:4:2}
ENDDAY=${JDATETIME:6:2}
ENDHOUR=${JDATETIME:8:2}
((LTRM=NDAYS*24-3))   # range=end-start
#((LTRM=NDAYS*24))

cp $RULES $RULED
sed -i "s/DDATE/$DDATE/" $RULED
sed -i "s/DTIME/$DTIME/" $RULED
sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
sed -i "s/ENDDAY/$ENDDAY/" $RULED
sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
sed -i "s/LTRM/$LTRM/" $RULED

cp $RULES_49 $RULED_49
sed -i "s/DDATE/$DDATE/" $RULED_49
sed -i "s/DTIME/$DTIME/" $RULED_49
sed -i "s/ENDYEAR/$ENDYEAR/" $RULED_49
sed -i "s/ENDMONTH/$ENDMONTH/" $RULED_49
sed -i "s/ENDDAY/$ENDDAY/" $RULED_49
sed -i "s/ENDHOUR/$ENDHOUR/" $RULED_49
sed -i "s/LTRM/$LTRM/" $RULED_49

FILE=$PATH_DATA/monthly_minmax_${ORIGIN}_fc_sfc_${PERIOD}.grib2
#FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
## filter the parameter 49 from the grib file before
## applying the rule. Do it separately for the others
echo "-----------------------------------------"
echo "Splitting wind gust (49)"
echo "and all other parameters into separate files"
echo "before processing"
echo "-----------------------------------------"
FILE_49=$PATH_DATA/49_monthly_minmax_${ORIGIN}_fc_sfc_${PERIOD}.grib2
param=49
cat >  filter_var << EOF
if ( param == $param )
{
  write "${FILE_49}";
}
EOF
grib_filter filter_var $FILE

FILE_OTHERS=$PATH_DATA/others_monthly_minmax_${ORIGIN}_fc_sfc_${PERIOD}.grib2
cat >  filter_var << EOF
if ( param != $param )
{
  write "${FILE_OTHERS}";
}
EOF
grib_filter filter_var $FILE




echo "Changing headers of monthly minmax of type fc for $PERIOD of $ORIGIN in $FILE"
#grib_filter -o $FILB $RULED $FILE
TMP1=$(echo $FILE_49|sed -e "1s/.grib2/_new_part1.grib2/")
grib_filter -o $TMP1 $RULED_49 $FILE_49
TMP2=$(echo $FILE_OTHERS|sed -e "1s/.grib2/_new_part2.grib2/")
grib_filter -o $TMP2 $RULED $FILE_OTHERS

echo "Removing temporary file $RULED"
echo "Removing temporary file $RULED_49"
rm $RULED
rm $RULED_49

