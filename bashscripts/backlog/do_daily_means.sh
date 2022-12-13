#!/usr/bin/env bash

PERIOD=202106
DOM=no-ar-cw
#for DOM in no-ar-ce no-ar-cw; do
  # AN files, instantaneous parameters
  sbatch carra_mean_an_insta_hl.sh $PERIOD $DOM
  sbatch carra_mean_an_insta_pl.sh $PERIOD $DOM
  sbatch carra_mean_an_insta_sol.sh $PERIOD $DOM
  sbatch carra_mean_an_insta_sfc.sh $PERIOD $DOM
  sbatch carra_mean_an_insta_ml_split.sh $PERIOD $DOM
  # FC files, instantaneous parameters
  sbatch carra_mean_fc_insta_sfc.sh $PERIOD $DOM
  # FC files, accumulations
  sbatch carra_mean_fc_sum.sh $PERIOD $DOM
#done

#for levtype in pl sfc sol; do 
#  for F in carra_mean*_${levtype}.sh; do
#     for DOM in no-ar-ce no-ar-cw; do	
#      echo "Submitting $F for $PERIOD and $DOM"
#      sbatch $F $PERIOD $DOM
#     done
#  done  
#done
