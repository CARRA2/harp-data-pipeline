#!/usr/bin/env bash

if [ -z $1 ]; then
 echo "Please provide period in format YYYYMM"
 echo "Note: this script only submits the carra_mean scripts"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 exit 1
else
 PERIOD=$1
 DOM=$2
fi

if [ -z $DOM ]; then
  for DOM in no-ar-ce no-ar-cw; do
    echo "Doing $DOM"
    sbatch ./monthly_means_insta_accum.sh $PERIOD $DOM
    sbatch ./monthly_means_insta_ml.sh $PERIOD $DOM
  done
else
    echo "Only doing $DOM"
    sbatch ./monthly_means_insta_accum.sh $PERIOD $DOM
    sbatch ./monthly_means_insta_ml.sh $PERIOD $DOM
fi
