#!/usr/bin/env bash

if [ -z $1 ]; then
 echo "Please provide period in format YYYYMM"
 echo "Note: this script only submits the carra_mean scripts"
 exit 1
else
 PERIOD=$1
fi

for DOM in no-ar-ce no-ar-cw; do
  # AN files, instantaneous parameters for hl,pl,sol and sfc
  sbatch daily_mean_an_insta_hl.sh $PERIOD $DOM
  sbatch daily_mean_an_insta_pl.sh $PERIOD $DOM
  sbatch daily_mean_an_insta_sol.sh $PERIOD $DOM
  sbatch daily_mean_an_insta_sfc.sh $PERIOD $DOM
  sbatch daily_mean_an_insta_ml.sh $PERIOD $DOM

  # FC files, instantaneous parameters
  sbatch daily_mean_fc_insta_sfc.sh $PERIOD $DOM
  # FC files, accumulations
  sbatch daily_sum_fc_accum_sfc.sh $PERIOD $DOM
done

