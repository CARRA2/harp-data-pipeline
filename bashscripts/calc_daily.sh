#!/usr/bin/env bash

echo "I am task3 in family1. mars extraction should be finished now. Calculating daily means..."

#
# There are 8 analyses with 3 steps per analysis per dag
# Number of days is the third argument (not used in current version)
#


NDAYS=$3
NTIME=8
echo $DAY
NSTEP=3



./grib_mean.x -i out.grb -o daily.grb -k time,step -n $(($NSTEP*$NTIME)) 

echo "Daily means finished and stored in daily.grb."
