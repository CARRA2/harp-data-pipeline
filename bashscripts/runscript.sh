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
export DAY=03

echo "Task1: Call Mars..."
bash call_mars.sh $YEAR $MONTH $DAY
echo "Task2: Change type to mix..."
grib_set -s type=fc output.grb out.grb
echo "TASK3: Calculate daily means..."
bash calc_daily.sh $YEAR $MONTH $DAY
echo "Task4: Calculate monthly means..."
bash calc_monthly.sh $YEAR $MONTH $DAY
echo "TASK5: Cleaning up..."
rm output.grb out.grb
