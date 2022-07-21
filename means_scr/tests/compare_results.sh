#!/usr/bin/env bash

# Compare the output from the mars mean and the output from 
MEAN_MARS=MEAN_MARS_FC_PL_20210604_00.grb
FILE_MARS=FC_PL_20210604_00.grb
MEAN_GMEAN=MEAN_GMEAN_PL_20210604_00.grb

if [ ! -f $MEAN_MARS ]; then
  #calc mean with mars
  echo "Calculating mean with mars"
  ./mars_mean_130_1000_pl.sh
  pid=$!
  wait $pid
fi
if [ ! -f $FILE_MARS ]; then
  echo "Getting file from mars"
 ./mars_pull_130_1000_pl.sh
fi

#calc mean with original 
../../src/grib_mean.x -i $FILE_MARS -o $MEAN_GMEAN -k step

#compare 
module load ecmwf-toolbox/2021.08.3.0
echo "----------------------------------------------------------------"
echo "Comparing $MEAN_MARS $MEAN_GMEAN"
echo "----------------------------------------------------------------"
grib_compare $MEAN_MARS $MEAN_GMEAN

