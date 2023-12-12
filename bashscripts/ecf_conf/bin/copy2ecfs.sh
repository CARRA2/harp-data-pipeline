#!/usr/bin/env bash
#SBATCH --mem-per-cpu=8GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra

EPATH=ec:CARRA/climate_means
LPATH=$SCRATCH/mars-pull/backlog
ml eclib

copy_monthly()
{
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying monthly files for $DOM to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/monthly*grib2  $EPATH/$DOM/$YYYY/$MM/
    SUMM=$LPATH/$DOM/$YYYY/$MM/summary_${DOM}_${PERIOD}.txt
    [ -f $SUMM ] && ecp $SUMM $EPATH/$DOM/$YYYY/$MM
}

copy_daily()
{
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying daily files for $DOM to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/daily*grib2  $EPATH/$DOM/$YYYY/$MM/
}

if [[ -z $1 ]] && [[ -z $2 ]]; then
  echo "Please provide period (YYYYMM) and domain"
  exit 1
else
  PERIOD=$1
  DOM=$2
fi
YYYY=$(substring $PERIOD 1 4)
MM=$(substring $PERIOD 5 6)

copy_monthly
copy_daily

