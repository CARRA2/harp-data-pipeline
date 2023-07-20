#!/usr/bin/env bash

if [ -z $1 ]; then
 echo "This script only submits the carra_mean scripts"
 echo "Please provide period in format YYYYMM"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 echo "If not provided, it will do both!"
 exit 1
else
 PERIOD=$1
 DOM=$2
fi

if [ -z $DOM ]; then
  for DOM in no-ar-ce no-ar-cw; do
    echo "Doing $DOM"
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
else
    echo "Only doing $DOM"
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
fi
