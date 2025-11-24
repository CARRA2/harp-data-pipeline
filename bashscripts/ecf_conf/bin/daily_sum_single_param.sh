#!/bin/bash
# Daily sum for a single accumulated parameter in FC files
# This script processes one parameter at a time to avoid crashes when individual parameters are missing

if [ -z $ECFPROJ_LIB ]; then
source env.sh
else
source ${ECFPROJ_LIB}/bin/env.sh
fi

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml ecmwf-toolbox
ml eclib

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=fc
step=3  
levtype=sfc
RE_WRITE=0

if [[ -z $1 ]]; then
  echo "Please provide period, domain, and parameter to process"
  echo "Example: 202106 no-ar-cw 228228"
  exit 1
else
  period=$1
  origin=$2
  param=$3
  day_beg=$4
  day_end=$5
  YYYY=$(substring $period 1 4)
  MM=$(substring $period 5 6)
  maxday_month
  [ -z $day_beg ] && day_beg=01
  [ -z $day_end ] && day_end=$MAXDAY
fi

echo "Processing parameter $param for period $period"

WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR

date_end=${period}${day_end}
date_beg=${period}${day_beg}
date_ydat=$(newdate -D ${period}${day_beg} -1)

# Mars staging for this parameter
alldates="$date_ydat/TO/$date_end"
echo "Doing mars staging for parameter $param for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,param=$param"
mars << eof
    stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof

echo "Doing mars retrieval and daily sum calculation for parameter $param"
for date in $(seq -w $date_beg $date_end); do
    gfile=$WDIR/daily_sum_${origin}_${type}_${levtype}_${date}_param_${param}.grib2
    if [[ -f $gfile ]] && [[ $RE_WRITE == 0 ]] ; then
     echo "$gfile is already downloaded"
    else
      echo "Going to pull the data for $gfile"	    
      ydat=$(newdate -D $date -1)
      rm -f $gfile
      com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,param=$param"
      mars << eof
      retrieve, $com, date=$ydat,time=12,step=18,fieldset=yd_12_18
      retrieve, $com, date=$ydat,time=12,step=12,fieldset=yd_12_12
      retrieve, $com, date=$date,time=00,step=18,fieldset=td_00_18
      retrieve, $com, date=$date,time=00,step=06,fieldset=td_00_06
      retrieve, $com, date=$date,time=12,step=12,fieldset=td_12_12
      retrieve, $com, date=$date,time=12,step=06,fieldset=td_12_06
      compute, formula="(yd_12_18 - yd_12_12) + (td_00_18 - td_00_06) + (td_12_12 - td_12_06)",
      target="$gfile"
eof
    fi
    chmod 755 $gfile
done

echo "Daily sum processing completed for parameter $param"
