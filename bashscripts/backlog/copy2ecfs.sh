#!/usr/bin/env bash
#SBATCH --mem-per-cpu=8GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra

EPATH=ec:CARRA/climate_means
LPATH=$SCRATCH/mars-pull/backlog
echo "Using this path for the local data: $LPATH"
ml eclib

cli()
{
if [ -z $PERIOD ]; then
 echo "Please provide period in format YYYYMM"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 exit 1
fi
}

copy_monthly()
{

if [ -z $DOM ]; then
  for DOM in no-ar-ce no-ar-cw; do
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying monthly files for $DOM to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/monthly*grib2  $EPATH/$DOM/$YYYY/$MM/
    SUMM=$LPATH/$DOM/$YYYY/$MM/summary_${DOM}_${PERIOD}.txt
    [ -f $SUMM ] && ecp $SUMM $EPATH/$DOM/$YYYY/$MM
  done
else
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying monthly files for $DOM to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/monthly*grib2  $EPATH/$DOM/$YYYY/$MM/
    SUMM=$LPATH/$DOM/$YYYY/$MM/summary_${DOM}_${PERIOD}.txt
    [ -f $SUMM ] && ecp $SUMM $EPATH/$DOM/$YYYY/$MM
fi
}
copy_daily()
{

if [ -z $DOM ]; then
  for DOM in no-ar-ce no-ar-cw; do
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying daily files for $DOM to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/daily*grib2  $EPATH/$DOM/$YYYY/$MM/
  done
else
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying daily files for $DOM to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/daily*grib2  $EPATH/$DOM/$YYYY/$MM/
fi
}

# if calling cli

PERIOD=$1
DOM=$2
if [ -z $PERIOD ]; then
 echo "Please provide period in format YYYYMM"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 exit 1
fi
YYYY=$(substring $PERIOD 1 4)
MM=$(substring $PERIOD 5 6)
copy_monthly
unset DOM
copy_daily

#for YYYY in 2020 2021 2022; do
#  for MM in $(seq -w 1 12); do
#    echo "Copying MONTHLY first"
#    copy_monthly
#    echo "Now copying DAILY"
#    copy_daily
#  done
#done
