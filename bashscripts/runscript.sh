#!/usr/bin/env bash
#SBATCH --error=/home/nhd/scripts/carra/carra_means/bashscripts/log.err
#SBATCH --output=/home/nhd/scripts/carra/carra_means/bashscripts/log.out
#SBATCH --job-name=carra_means
source env.sh
export YEAR=$1
export MONTH=$2

# Some lines to remind people to provide args:
if [[ -z $1 ]] && [[ -z $2 ]]; then
  echo "Please provide year and month in format: YYYY MM (ie, 2009 09)"
  exit 1
fi

#
# The following line calculates the number of days in the month.
# For now, we just take the first 3 days to limit cpu time
# The master script takes two input arguments: YYYY MM
# it calculates by itself the number of days
# Note that in the current version the script cleans up itself
#

#export DAY=$(date --date="$YEAR/$MONTH/1 + 1 month - 1 day" +"%d")
#This is the final day to process on a the given month
if [ -z $3 ]; then
   export DAY=7
else
   DAY=$3
fi
DOMONTH=0 # if 1 does the monthly mean
#This is the first output from MARS.
OUTMARS_EAST=$SCRATCH/mars-pull/output_east.grb
OUTMARS_WEST=$SCRATCH/mars-pull/output_west.grb

#This is the output from MARS after doing the grib_set to fix the problem with an/fc
OUT_EAST=$SCRATCH/mars-pull/out_east.grb
OUT_WEST=$SCRATCH/mars-pull/out_west.grb

#This is the output from the daily mean
DAILY_EAST=$SCRATCH/mars-pull/daily_east.grb
DAILY_WEST=$SCRATCH/mars-pull/daily_west.grb

#This is the output from the monthly mean
MONTHLY_EAST=$SCRATCH/mars-pull/monthly_east.grb
MONTHLY_WEST=$SCRATCH/mars-pull/monthly_west.grb

echo "#############################################"
echo "TASK1: Call Mars for East domain"
echo "#############################################"


ORIGIN=no-ar-ce
./call_mars.sh $YEAR $MONTH $DAY $ORIGIN $OUTMARS_EAST

echo "#############################################"
echo "TASK1: Call Mars for West domain"
echo "#############################################"
ORIGIN=no-ar-cw
./call_mars.sh $YEAR $MONTH $DAY $ORIGIN $OUTMARS_WEST

echo "#############################################"
echo "TASK2: Change type to mix for east..."
echo "#############################################"
grib_set -s type=fc $OUTMARS_EAST $OUT_EAST

echo "#############################################"
echo "TASK2: Change type to mix for west..."
echo "#############################################"
grib_set -s type=fc $OUTMARS_WEST $OUT_WEST

rm $OUTMARS_EAST $OUTMARS_WEST

echo "#############################################"
echo "TASK3: Calculate daily means for east..."
echo "#############################################"
./calc_daily.sh $YEAR $MONTH $DAY $OUT_EAST $DAILY_EAST

echo "#############################################"
echo "TASK3: Calculate daily means for west..."
echo "#############################################"
./calc_daily.sh $YEAR $MONTH $DAY $OUT_WEST $DAILY_WEST

# I should only do this if there is enough data for a month
if [ $DOMONTH == 1 ]; then
  echo "#############################################"
  echo "TASK4: Calculate monthly means for east..."
  echo "#############################################"
  ./calc_monthly.sh $YEAR $MONTH $DAY $DAILY_EAST $MONTHLY_EAST
  
  echo "#############################################"
  echo "TASK4: Calculate monthly means for west..."
  echo "#############################################"
  ./calc_monthly.sh $YEAR $MONTH $DAY $DAILY_WEST $MONTHLY_WEST
fi

echo "#############################################"
echo "TASK5: Cleaning up..."
echo "#############################################"
rm $OUT_EAST $OUT_WEST
