#!/usr/bin/env bash

DATADIR=/ec/res4/scratch/nhd/mars-pull
ndays=4

./grib_mean.x -i mars_fetch_examples/output_r2.grb  -o mean_r2.grb -k date -n $ndays 
./grib_mean.x -i mars_fetch_examples/output_msl.grb  -o mean_msl.grb -k date -n $ndays 
