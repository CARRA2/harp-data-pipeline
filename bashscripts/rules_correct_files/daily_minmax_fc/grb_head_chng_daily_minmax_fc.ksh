#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for daily minmax, forecasts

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
echo "Changing headers of daily minmax/insta for $PERIOD of $ORIGIN in $PATH_DATA"

## This is required for newdate
#module load obstat
RULES=grb_head_chng_daily_minmax_fc_rules
RULES_49=grb_head_chng_daily_minmax_fc_rules_49 #only for wind gust

RULED=${RULES}_${PERIOD}_${ORIGIN}
RULED_49=${RULES_49}_${PERIOD}_${ORIGIN}

ITIME=00
DTIME=0
for DATE in $(seq -w $date_beg $date_end); do
  echo "Processing $DATE"
  IDATETIME=${DATE}${ITIME}
  JDATETIME=$( newdate $IDATETIME 24 )
  DDATE=$DATE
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

  cp $RULES_49 $RULED_49
  sed -i "s/DDATE/$DDATE/" $RULED_49
  sed -i "s/DTIME/$DTIME/" $RULED_49
  sed -i "s/ENDYEAR/$ENDYEAR/" $RULED_49
  sed -i "s/ENDMONTH/$ENDMONTH/" $RULED_49
  sed -i "s/ENDDAY/$ENDDAY/" $RULED_49
  sed -i "s/ENDHOUR/$ENDHOUR/" $RULED_49

## filter the parameter 49 from the grib file before
## applying the rule. Do it separately for the others
echo "-----------------------------------------"
echo "Splitting wind gust (49)"
echo "and all other parameters into separate files"
echo "before processing"
echo "-----------------------------------------"
FILE=$PATH_DATA/daily_minmax_${ORIGIN}_fc_sfc_${DATE}.grib2
#FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
FILE_49=$PATH_DATA/49_daily_minmax_${ORIGIN}_fc_sfc_${DATE}.grib2
param=49
cat >  filter_49_${ORIGIN}_${DATE} << EOF
if ( param == $param )
{
  write "${FILE_49}";
}
EOF
grib_filter filter_49_${ORIGIN}_${DATE} $FILE
rm filter_49_${ORIGIN}_${DATE}

FILE_OTHERS=$PATH_DATA/others_daily_minmax_${ORIGIN}_fc_sfc_${DATE}.grib2
cat >  filter_others_${ORIGIN}_${DATE} << EOF
if ( param != $param )
{
  write "${FILE_OTHERS}";
}
EOF
grib_filter filter_others_${ORIGIN}_${DATE} $FILE

rm filter_others_${ORIGIN}_${DATE}

  #for FILE in $(ls $PATH_DATA/daily_minmax_${ORIGIN}_fc_sfc_${DATE}.grib2); do
   #FILE=$PATH_DATA/daily_minmax_${ORIGIN}_fc_sfc_${DATE}.grib2
   #grib_filter -o $FILB $RULED $FILE
   #parameter 49 
    TMP2=$(echo $FILE_OTHERS|sed -e "1s/.grib2/_new_part2.grib2/")
    grib_filter -o $TMP2 $RULED $FILE_OTHERS
    TMP1=$(echo $FILE_49|sed -e "1s/.grib2/_new_part1.grib2/")
    grib_filter -o $TMP1 $RULED_49 $FILE_49
  #done #FILE
done #DATE
echo "Removing temporary file $RULED"
echo "Removing temporary file $RULED_49"
rm $RULED $RULED_49

