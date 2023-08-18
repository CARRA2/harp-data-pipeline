#!/usr/bin/env bash
EPATH=ec:CARRA/climate_means
LPATH=$SCRATCH/mars-pull/backlog
ml eclib
if [ -z $1 ]; then
 echo "Note: this script only copies monthly data to ecfs"
 echo "Please provide period in format YYYYMM"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 exit 1
else
 PERIOD=$1
 DOM=$2
fi

YYYY=$(substring $PERIOD 1 4)
MM=$(substring $PERIOD 5 6)
if [ -z $DOM ]; then
  for DOM in no-ar-ce no-ar-cw; do
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying monthly files to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/monthly*grib2  $EPATH/$DOM/$YYYY/$MM/
    echo "copying daily files to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/daily*grib2  $EPATH/$DOM/$YYYY/$MM/
  done
else
    LOCAL=$LPATH/$DOM/$YYYY/$MM
    emkdir -p $EPATH/$DOM/$YYYY/$MM
    echo "copying data to $EPATH/$DOM/$YYYY/$MM"
    ecp $LOCAL/monthly*grib2  $EPATH/$DOM/$YYYY/$MM/
fi
