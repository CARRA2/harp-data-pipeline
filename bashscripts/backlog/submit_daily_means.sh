#!/usr/bin/env bash

if [ -z $1 ]; then
 echo "Please provide period in format YYYYMM"
 echo "Note: this script only submits the carra_mean scripts"
 exit 1
else
 PERIOD=$1
fi
#DOM=no-ar-cw
for DOM in no-ar-ce no-ar-cw; do
  # AN files, instantaneous parameters for hl,pl,sol and sfc
  sbatch carra_mean_an_insta_hl.sh $PERIOD $DOM
  sbatch carra_mean_an_insta_pl.sh $PERIOD $DOM
  sbatch carra_mean_an_insta_sol.sh $PERIOD $DOM
  sbatch carra_mean_an_insta_sfc.sh $PERIOD $DOM

  # AN files. This one does only the extraction and splitting. 
  # The daily and monthly means are done in
  sbatch carra_mean_an_insta_ml_split.sh $PERIOD $DOM

  # FC files, instantaneous parameters
  sbatch carra_mean_fc_insta_sfc.sh $PERIOD $DOM
  # FC files, accumulations
  sbatch carra_mean_fc_sum.sh $PERIOD $DOM
done

