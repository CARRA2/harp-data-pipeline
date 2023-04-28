#!/bin/bash
# BACKLOG for HL levels, AN files
# All data is staged, retrieved and processed below. The output is one single file
# The output is one file per day with all the daily means for the given level type

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra

source env.sh #set some environment variables below
ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
#source $HOME/bin/utils.sh #a few other functions I need below

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=an  
step=3 
levtype=hl
levelist="500/400/300/250/200/150/100/75/50/30/15" 
param=$CARRA_PAR_AN_HL

if [[ -z $1 ]]; then
  echo "Please provide period and domain to process"
  echo "Example: 202106 no-ar-cw"
  exit 1
else
  period=$1
  origin=$2
fi

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)

#this is now done in env.sh
#WDIR=$SCRATCH/mars-pull/backlog/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
#get the date of yesterday for the start of the period
date_end=${period}$MAXDAY
date_beg=${period}01

#including the date before the beginning for ydat below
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
    #1. pull the data
    gfile=$WDIR/${origin}_${type}_${levtype}_${date}.grib2
    if [[ ! -s $gfile ]] ; then
      ydat=$(newdate -D $date -1)
     com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
     mars << eof
     retrieve, $com, date=$date,time=0/to/21/by/3,target="$gfile"
eof
    fi
  base=$(basename $gfile)
  mfile=$WDIR/daily_mean_${base}

  #$gmean -k date,time -i $gfile -o $mfile -s date=$date,time=00,step=24 -n 8
  #ls -lh $mfile $gfile
  $gmean -k time,step -i $gfile -o $mfile -n 8
  chmod 755 $mfile

done

#remove the temporary files
rm -f $WDIR/${origin}_${type}_${levtype}_*.grib2
