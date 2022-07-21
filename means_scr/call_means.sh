#!/usr/bin/env bash
#SBATCH --error=/home/nhd/scripts/carra/carra_means/means_scr/log.err
#SBATCH --output=/home/nhd/scripts/carra/carra_means/means_scr/log.out
#SBATCH --job-name=calc_mean


module load conda
conda activate py38
if [[ -z $1 ]]; then
  echo "Please provide path"
  exit 1
else
  DATA_PATH=$1	
  echo "Using $DATA_PATH"
fi


#Call the data for the domain ORIGIN
python calc_means.py -data_path $DATA_PATH -daily_mean

