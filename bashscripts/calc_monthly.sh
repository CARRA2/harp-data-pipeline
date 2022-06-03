#!/usr/bin/env bash
source env.sh
#
# Function takes three arguments: YYYY MM DD
# In the current version, only the third argument is used
#



echo "I am task4 in family1. Daily means used to calculate monthly mean..."

#
# Calculates the monthly mean based on the daily means
# Number of days is gathered as the third input argument
#


DD=$3

# Compute monthly mean from daily mean
INFILE=$4
OUTFILE=$5

$GMEAN -i $INFILE -o $OUTFILE -k date -n $DD
