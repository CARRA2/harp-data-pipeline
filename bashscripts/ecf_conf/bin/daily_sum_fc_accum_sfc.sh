#!/bin/bash
# BACKLOG for SFC levels, SUM of ACCUMULATED variables in FC files
# Maybe here only makes sense to include the precipitation?
# All data is staged, retrieved and processed below. The output is one single file
# The output is one file per day with all the daily means for the given level type
if [ -z $ECFPROJ_LIB ]; then
source env.sh
else
source ${ECFPROJ_LIB}/bin/env.sh #set some environment variables below
fi

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
#source $HOME/bin/utils.sh #a few other functions I need below

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=fc
step=3  
levtype=sfc
#This list I got from the google doc in https://docs.google.com/document/d/1rULkNAdFGBgzksslRGZNvhwB03xR8vkWrEozhMS6dgM/edit#
param=$CARRA_PAR_FC_ACC
#param="228228/235015/260645/174008/260430/260259/235072/146/147/260264"
RE_WRITE=0 #for testing. Set to 1 if want to re-write the data



if [[ -z $1 ]]; then
  echo "Please provide period and domain to process"
  echo "Example: 202106 no-ar-cw"
  echo "With parameter: 202106 no-ar-cw -p 47"
  echo "With day range: 202106 no-ar-cw 01 15"
  exit 1
else
  period=$1
  origin=$2
  shift 2
  
  # Parse remaining arguments
  while [[ $# -gt 0 ]]; do
    case $1 in
      -p|--param)
        param=$2
        shift 2
        ;;
      *)
        # Positional arguments are day_beg and day_end
        if [[ -z $day_beg ]]; then
          day_beg=$1
        else
          day_end=$1
        fi
        shift
        ;;
    esac
  done
  
  YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
  MM=$(substring $period 5 6)
  maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
  [ -z $day_beg ] && day_beg=01
  [ -z $day_end ] && day_end=$MAXDAY
fi




WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR

#get the date of yesterday for the start of the period
date_end=${period}${day_end}
date_beg=${period}${day_beg}
date_ydat=$(newdate -D ${period}${day_beg} -1)

#Call the mars staging first...
alldates="$date_ydat/TO/$date_end"
echo "Doing mars staging for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,param=$param"
 mars << eof
     stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof

echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end"
IFS='/' read -ra PARAM_ARRAY <<< "$param"

# Determine if we're processing a single parameter or multiple
if [ ${#PARAM_ARRAY[@]} -eq 1 ]; then
  # Single parameter - use parameter-specific filename
  file_suffix="_param${param}"
else
  # Multiple parameters - use generic filename
  file_suffix=""
fi

for date in $(seq -w $date_beg $date_end); do
    gfile=$WDIR/daily_sum_${origin}_${type}_${levtype}_${date}${file_suffix}.grib2
    if [[ -f $gfile ]] && [[ $RE_WRITE == 0 ]] ; then
     echo "$gfile is already downloaded"
    else
      echo "Going to pull the data for $gfile"	    
      ydat=$(newdate -D $date -1)
      rm -f $gfile
      for single_param in "${PARAM_ARRAY[@]}"; do
        com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,param=$single_param"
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
      done
    fi
    chmod 755 $gfile
done
