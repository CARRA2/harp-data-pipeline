#!/usr/bin/env bash
# BACKLOG for SFC levels, AN files
# Slurm or bash script to grab data for  instantaneous variables on SFC levels
# Following Hans Hersbasch suggestions: pull all variables in one file at once

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --output=means_an_insta_sfc.%j.out
#SBATCH --error=means_an_insta_sfc.%j.err
#SBATCH --account=c3srra


ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
source $HOME/bin/utils.sh #a few other functions I need below

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=an  
step=3  
levtype=sfc
levelist=off
#removed here static variables: 31/172/173/228002
param="33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/174008/228141/228164/260057/260107/260108/260242/260260/260430/260509"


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
WDIR=$SCRATCH/mars-pull/backlog/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
#get the date of yesterday for the start of the period
date_end=${period}$MAXDAY
date_beg=$(newdate -D ${period}01 -1)

#Call the mars staging first...
alldates="$date_beg/TO/$date_end"
param="all"
echo "Doing mars staging for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
 mars << eof
     stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof

echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end"
for date in $(seq -w $date_beg $date_end); do
    #1. pull the data
    gfile=$WDIR/${origin}_${type}_${levtype}_${date}_insta.grib
    if [[ ! -s $gfile ]] ; then
      ydat=$(newdate -D $date -1)
     com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
     #this mars call retrieves current day and the day before
     mars << eof
     retrieve, $com, date=$ydat,time=21          ,target="$gfile"
     retrieve, $com, date=$date,time=0/to/18/by/3,target="$gfile"
eof
    fi
    mfile=${gfile}.daily_mean
  $gmean -k date,time -i $gfile -o $mfile -s date=$date,time=00,step=24 -n 8
  ls -lh $mfile $gfile

done

#remove the files
rm -f $WDIR/${origin}_${type}_${levtype}_*.grib
