#!/usr/bin/env bash
# calculate the accumulations for the backlog
#    Each file contains all days for a whole month, one cycle, for one variable.
#    For total precipitation, we calculate differences in 6h steps, this way
#
#    T(12,day-1)+18 [hour 6 of today] - T(12,day-1)+12  [hour 0 of  today]
#    T(00,day)+12 [hour 12 of today]  - T(00,day)+6 [hour 6 of today]
#    T(00,day)+18 [hour 18 of today] - T(00,day)+12 [hour 12 or today]
#    T(12,day)+12 [hour 24 of today] - T(12,day)+6 [hour 18 of today]
# The numbers below were elected based on the steps shown by cdo, after
# also compared to the ones displayed by grib_ls to check we are selecting
# the correct steps

GBIN=/home/nhd/scripts/carra/carra_means/src/grib_mean.x
module load ecmwf-toolbox/2021.08.3.0
module load cdo

if [[ -z $1 ]] && [[ -z $2 ]]; then
 echo "Please provide the year-month in YYYYMM format (ie, 202106)"
 echo "and domain (ie, no-ar-ce or no-ar-cw)"
 exit 1
else
 YYYYMM=$1	
 DOMAIN=$2
fi


MM=$(echo $YYYYMM | awk '{print substr($1,5,2)}')
YYYY=$(echo $YYYYMM | awk '{print substr($1,1,4)}')
MEANS_OUT=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/daily_means
[ -d $MEANS_OUT ] && mkdir -p $MEANS_OUT

#DOMAIN=no-ar-ce
#DATE=20210602
get_yday() 
{
    #YDAY=$(date --date "1 days ago" +'%Y%m%d')
    YDAY=$(date -d "$DATE - 1 days" +'%Y%m%d')
    #YYYYMM=${YYYY}${MM}
}    

sel_maxday()
{
    case ${MM} in
          01|03|05|07|08|10|12) MAXDAY="31";;
          04|06|09|11) MAXDAY="30";;
          02) MAXDAY="28";;
    esac
    if [ $(expr ${YYYY} % 4) -eq 0      ]; then
          if [ $MAXDAY -eq 28      ] ; then
            MAXDAY=29
          fi
    fi	  
}


accum_tot_prec()
{
  #source files to the precip data. Can use the same monthly file from day 2 last_day-1
  TP_00=$SCRATCH/mars-pull/backlog/${DOMAIN}/2021/$MM/00/fc_sfc_228228_${YYYYMM}_00.grib2
  TP_12=$SCRATCH/mars-pull/backlog/${DOMAIN}/2021/$MM/12/fc_sfc_228228_${YYYYMM}_12.grib2
  
  #1. Extract the days and cycles I need, using grib_filter. These files are temporary
  TP_12z_yday=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/tmp_fc_sfc_228228_${YDAY}_12.grib2
  TP_00z_today=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/tmp_fc_sfc_228228_${DATE}_00.grib2
  TP_12z_today=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/tmp_fc_sfc_228228_${DATE}_12.grib2
  
  #----------------------------------------------------------------------
  #split file for total precipitation at 12z the day before
  SPLIT=split_rule_tp
cat <<EOF_split > $SPLIT
if (( paramId == 228228 && levelType == 1 && level == 0 && date == $YDAY ))
    {
    write "$TP_12z_yday";
    }
EOF_split
  grib_filter $SPLIT $TP_12
  
  #to check time steps:
  #cdo info $TP_12z_yday
  #grib_ls -p date,time,step $TP_12z_yday
  
  #Calculate this:  T(12,day-1)+18 [hour 6 of today] - T(12,day-1)+12  [hour 0 of  today]
  echo "Subtracting hours 06 and 00"
  ACC_00_06=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/tp_acc_00_06_$DATE.grib2
  cdo sub -seltimestep,10 $TP_12z_yday  -seltimestep,8 $TP_12z_yday $ACC_00_06
  
  #----------------------------------------------------------------------
  #split file for total precipitation at 00z the current day
cat <<EOF_split > $SPLIT
  if (( paramId == 228228 && levelType == 1 && level == 0 && date == $DATE ))
      {
      write "$TP_00z_today";
      }
EOF_split
  
  grib_filter $SPLIT $TP_00

  # to check time steps:
  #cdo info $TP_00z_today #to check time steps
  #grib_ls -p date,time,step $TP_00z_today

  #Calculate this:    T(00,day)+12 [hour 12 of today]  - T(00,day)+6 [hour 6 of today]
  echo "Subtracting hours 12 and 06"
  ACC_06_12=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/tp_acc_06_12_$DATE.grib2
  cdo sub -seltimestep,8 $TP_00z_today -seltimestep,6 $TP_00z_today $ACC_06_12
  
  #----------------------------------------------------------------------
  #split file for total precipitation at 12z the current day
cat <<EOF_split > $SPLIT
  if (( paramId == 228228 && levelType == 1 && level == 0 && date == $DATE ))
      {
      write "$TP_12z_today";
      }
EOF_split
  
  grib_filter $SPLIT $TP_12
  # to check time steps:
  #cdo info $TP_00z_today #to check time steps
  #grib_ls -p date,time,step $TP_00z_today
  # Calculate this:    T(00,day)+18 [hour 18 of today] - T(00,day)+12 [hour 12 or today]
  echo "Subtracting hours 18 and 12"
  ACC_12_18=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/tp_acc_12_18_$DATE.grib2
  cdo sub -seltimestep,10 $TP_00z_today -seltimestep,8 $TP_00z_today $ACC_12_18
  
  # to check time steps:
  #cdo info $TP_12z_today #to check time steps
  #grib_ls -p date,time,step $TP_12z_today

  # Calculate this:   T(12,day)+12 [hour 24 of today] - T(12,day)+6 [hour 18 of today]
  echo "Subtracting hours 24 and 18"
  ACC_18_24=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/tp_acc_18_24_$DATE.grib2
  #cdo sub -seltimestep,12 $TP_12z_today -seltimestep,10 $TP_12z_today $ACC_18_24
  cdo sub -seltimestep,8 $TP_12z_today -seltimestep,6 $TP_12z_today $ACC_18_24


  #Calculate the mean
  ACC_MEAN=$MEANS_OUT/day_mean.228228.sfc.$DATE.grib2
  $GBIN -i  $ACC_00_06 -i $ACC_06_12 -i $ACC_12_18 -i $ACC_18_24 -k step -o $ACC_MEAN

  # Add them all?
  #ACCMEAN=$SCRATCH/mars-pull/backlog/${DOMAIN}/$YYYY/$MM/fc_sfc_228228_$DATE.grib2
  #cdo enssum $ACC_00_06 $ACC_06_12 $ACC_12_18 $ACC_18_24 $ACC_DAY

  #checking the steps of the input files
  for F in $ACC_00_06 $ACC_06_12 $ACC_12_18 $ACC_18_24; do
    grib_ls -p date,time,step $F	  
  done
  exit

  #Remove the tmp files
  #echo "Removing all the temporary accumulation files"
  #rm $TP_12z_yday $TP_00z_today $TP_12z_today
  #rm $ACC_00_06 $ACC_06_12 $ACC_12_18 $ACC_18_24

}

echo "Doing backlog for the accumulated quantities (TOTAL PREC ONLY for the moment)"
sel_maxday
FIRST_DAY=02
for DATE in $(seq -w ${YYYYMM}${FIRST_DAY} ${YYYYMM}${MAXDAY}); do
  get_yday
  echo "Going through $DATE and $YDAY"
  accum_tot_prec
done

#calculate daily means
