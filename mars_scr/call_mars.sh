#!/usr/bin/env bash
#SBATCH --error=/home/nhd/scripts/carra/carra_means/mars_scr/log.err
#SBATCH --output=/home/nhd/scripts/carra/carra_means/mars_scr/log.out

module load conda
conda activate py38
YEAR=2021
MONTH=06
if [[ -z $1 ]] && [[ -z $2 ]]; then
  DAY1=02
  DAY2=02
  echo "Using hard-coded days: extracting mars data from $YEAR$MONTH$DAY1 to $YEAR$MONTH$DAY2"
else
  DAY1=$1
  DAY2=$2  
  echo "Using days provided by user: extracting mars data from $YEAR$MONTH$DAY1 to $YEAR$MONTH$DAY2"
fi

MARS_PATH=/ec/res4/scratch/nhd/mars-pull/$YEAR/$MONTH/$DAY1
ORIGIN=no-ar-ce
[ ! -d $MARS_PATH ] && mkdir -p $MARS_PATH
#python parse_mars_params.py -year 2021 -month 06 -days 01-01 -level "100/15/150/200/250/30/300/400/50/500/75" -levtype hl -param 10 -origin no-ar-ce 

#Call the data for the domain ORIGIN
python parse_mars_params.py -year $YEAR -month $MONTH -days $DAY1-$DAY2 -origin $ORIGIN -mars_script_path $MARS_PATH -mars_retrieve

#Just print the table
#python parse_mars_params.py -print_table
