#!/usr/bin/env bash
PERIOD=202106

for F in carra_mean*sh; do
 for DOM in no-ar-ce no-ar-cw; do	
  echo "Submitting $F for $PERIOD and $DOM"
  sbatch $F $PERIOD $DOM
done
done
