#!/bin/ksh

## example ksh script for amending CARRA GRIB headers for daily mean, analyses

#set -evx
source ./env.sh
source ./load_eccodes.sh

## This is required for grib_filter
# module load ecmwf-toolbox
#module unload ecmwf-toolbox
#export PATH=/perm/marm/eccodes_2.33.1/bin:$PATH
#export ECCODES_DIR=/perm/marm/eccodes_2.33.1

#module load ecmwf-toolbox/2024.02.0.0
ml eclib

if [ -z $1 ]; then
  echo "Please provide 3 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  echo "level (sfc,sol,hl,ml or pl)"
  exit
else
  PERIOD=$1
  ORIGIN=$2
  LEVEL=$3
fi

YYYY=$(substring $PERIOD 1 4) #substring is parf ot the eclib tools
MM=$(substring $PERIOD 5 6)
maxday_month # gives MAXDAY, requires MM and YYYY to be set
date_beg=${PERIOD}01
date_end=${PERIOD}${MAXDAY}
ENDHOUR=21

RULES=grb_head_chng_daily_mean_an_rules
RULED=${RULES}_${PERIOD}_${ORIGIN}
ENDYEAR=${date_beg:0:4}
ENDMONTH=${date_beg:4:2}
PATH_DATA=$MEANS_OUTPUT/$ORIGIN/$ENDYEAR/$ENDMONTH
echo "Changing headers of daily an/insta for $PERIOD of $ORIGIN in $PATH_DATA"

for DATE in $(seq -w $date_beg $date_end); do
  echo "Processing $DATE"
  DDATE=$DATE
  DTIME=0
  ENDYEAR=${DATE:0:4}
  ENDMONTH=${DATE:4:2}
  ENDDAY=${DATE:6:2}
  cp $RULES $RULED
  sed -i "s/DDATE/$DDATE/" $RULED
  sed -i "s/DTIME/$DTIME/" $RULED
  sed -i "s/ENDYEAR/$ENDYEAR/" $RULED
  sed -i "s/ENDMONTH/$ENDMONTH/" $RULED
  sed -i "s/ENDDAY/$ENDDAY/" $RULED
  sed -i "s/ENDHOUR/$ENDHOUR/" $RULED
  for FILE in $(ls $PATH_DATA/daily_mean_${ORIGIN}_an_${LEVEL}_${DATE}.grib2) ;do
#  FILE_FILTERED=$(echo $FILE|sed -e "1s/.grib2/_filtered.grib2/")
#cat >  filter_173 << EOF
#if ( param != 173 )
#{
#  write "${FILE_FILTERED}";
#}
#EOF
#grib_filter filter_173 $FILE

    FILB=$(echo $FILE|sed -e "1s/.grib2/_new.grib2/")
    echo "Doing $FILE"
    grib_filter -o $FILB $RULED $FILE
    #echo "Doing $FILE_FILTERED"
    #grib_filter -o $FILB $RULED $FILE_FILTERED
  done #FILE
done #DATE

echo "Removing temporary file $RULED"
rm $RULED
