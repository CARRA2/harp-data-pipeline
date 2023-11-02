#!/bin/bash
# BACKLOG for SFC levels, FC files
# All data is staged, retrieved and processed below. The output is one single file
# The output is one file per day with all the daily means for the given level type

# This file processes a few surface parameters not found in the analysis files.
# They are all min/max or some sort. The daily mean of the day is based on the
# min or max or the corresponding variable. See below for details

source ${ECFPROJ_LIB}/bin/env.sh #set some environment variables below
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get corr ect dates, including leap years


gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=fc
step="3"
levtype=sfc
levelist=off
#these are the only insta params apperaring exclusively in fc files. Removed the static ones
#Currently considering only the min/max variables below:
#10m eastward wind gust since previous post-processing. CODE: 260646
#10m northward wind gust since previous post-processing. CODE: 260647
#10m wind gust since previous post-processing:          CODE: 49
#Maximum 2m temperature since previous post-processing  CODE: 201 
#Minimum 2m temperature since previous post-processing  CODE: 202

param=$CARRA_PAR_FC_SFC #This is only used in the mars "staging" part. The retrievals are done separately


calc_min_or_max()
{
# calculate min or max per day using a python script
  #This conflicted with the other modules when loading it, so
  #pointing to the python binary directly
  #ml conda 
  #conda activate py38
  BNAME=$(basename $IN)
  OUT=$WDIR/tmp_${BNAME} #tmp_daily_minmax_${origin}_${type}_${levtype}_$period.grib2
  echo "Doing $param in $IN"
  PY=/perm/nhd/conda/envs/glat/bin/python
  $PY ${ECFPROJ_LIB}/bin/calc_daily_minmax.py $IN $OUT $param $origin $period
  mv $OUT $IN

}






if [[ -z $1 ]]; then
  echo "Please provide period and domain to process"
  echo "Example: 202106 no-ar-cw"
  exit 1
else
  period=$1
  origin=$2
  day_beg=$3
  day_end=$4
  #If I give two extra arguments it will set the initial and final of the month
  #Otherwise it will do the whole month. This is just for testing
  YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
  MM=$(substring $period 5 6)
  maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
  [ -z $day_beg ] && day_beg=01
  [ -z $day_end ] && day_end=$MAXDAY
fi

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)

WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
#get the date of yesterday for the start of the period
date_end=${period}${day_end}
date_beg=${period}${day_beg}

#Call the mars staging first...
alldates="$date_beg/TO/$date_end"
#param="all"
echo "Doing mars staging for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
 mars << eof
     stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof

echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end"
for date in $(seq -w $date_beg $date_end); do
    ydat=$(newdate -D $date -1)

    #writing the codes explicitly below, since I will use max or min depending on the variable
    #merging everything in one file at the end, since I do not want to re-write the variables
    # (maybe there is a way to do that)

    #tmax
    param=201
    g_tmax=$WDIR/${param}_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=$param,time=0000/0300/0600/0900/1200/1500/1800/2100,step=$step"
mars << eof
     retrieve, $com, date=$ydat,time=21          ,target="$g_tmax"
     retrieve, $com, date=$date,time=0/to/18/by/3,target="$g_tmax"
eof
    IN=$g_tmax
    echo "input file $IN"
    calc_min_or_max

    #tmin
    param=202
    g_tmin=$WDIR/${param}_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=$param,time=0000/0300/0600/0900/1200/1500/1800/2100,step=$step"
mars << eof
     retrieve, $com, date=$ydat,time=21          ,target="$g_tmin"
     retrieve, $com, date=$date,time=0/to/18/by/3,target="$g_tmin"
eof
    IN=$g_tmin
    calc_min_or_max

    #10m wind gust
    param=49
    g_wg=$WDIR/${param}_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=$param,time=0000/0300/0600/0900/1200/1500/1800/2100,step=$step"
mars << eof
     retrieve, $com, date=$ydat,time=21          ,target="$g_wg"
     retrieve, $com, date=$date,time=0/to/18/by/3,target="$g_wg"
eof
    IN=$g_wg
    calc_min_or_max


    #10m eastward wind gust
    param=260646
    g_wge=$WDIR/${param}_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=$param,time=0000/0300/0600/0900/1200/1500/1800/2100,step=$step"
mars << eof
     retrieve, $com, date=$ydat,time=21          ,target="$g_wge"
     retrieve, $com, date=$date,time=0/to/18/by/3,target="$g_wge"
eof
    IN=$g_wge
    calc_min_or_max

    #10m northward wind gust
    param=260647
    g_wgn=$WDIR/${param}_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=$param,time=0000/0300/0600/0900/1200/1500/1800/2100,step=$step"
mars << eof
     retrieve, $com, date=$ydat,time=21          ,target="$g_wgn"
     retrieve, $com, date=$date,time=0/to/18/by/3,target="$g_wgn"
eof
    IN=$g_wgn
    calc_min_or_max

    mfile=$WDIR/daily_minmax_${origin}_${type}_${levtype}_${date}.grib2
    cat $g_tmin $g_tmax $g_wg $g_wge $g_wgn  > $mfile
    chmod 755 $mfile

done

#remove the temporary files
rm -f $WDIR/201_${origin}_${type}_${levtype}_*.grib2
rm -f $WDIR/202_${origin}_${type}_${levtype}_*.grib2
rm -f $WDIR/49_${origin}_${type}_${levtype}_*.grib2
rm -f $WDIR/260*_${origin}_${type}_${levtype}_*.grib2
