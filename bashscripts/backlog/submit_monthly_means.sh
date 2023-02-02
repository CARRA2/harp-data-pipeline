#!/usr/bin/env bash

if [ -z $1 ]; then
 echo "Please provide period in format YYYYMM"
 echo "Note: this script only submits the carra_mean scripts"
 exit 1
else
 PERIOD=$1
fi

for DOM in no-ar-ce no-ar-cw; do
  sbatch ./monthly_means_insta_accum.sh $PERIOD $DOM
  sbatch ./monthly_means_insta_ml.sh $PERIOD $DOM
done

