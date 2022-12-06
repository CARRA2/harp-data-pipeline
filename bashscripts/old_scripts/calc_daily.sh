#!/usr/bin/env bash
source env.sh
echo "I am task3 in family1. mars extraction should be finished now. Calculating daily means..."

#
# There are 8 analyses with 3 steps per analysis per dag
# Number of days is the third argument (not used in current version)
#


NDAYS=$3 #set in master script
NTIME=8 #the hours
echo $DAY #This one is set in masterscript
NSTEP=3 #the step between hours
echo "DAILY MEANS CALCULATION"
echo "Setting NTIME=$NTIME and NSTEP=$NSTEP"
INFILE=$4
OUTFILE=$5

$GMEAN -i $INFILE -o $OUTFILE -k time,step -n $(($NSTEP*$NTIME)) 
echo "Daily means finished and stored in $OUTFILE"
