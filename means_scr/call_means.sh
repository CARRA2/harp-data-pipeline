#!/usr/bin/env bash
#SBATCH --error=log-means-%j.err
#SBATCH --output=log-means-%j.out
#SBATCH --job-name=calc_mean

DAILY=1
MONTHLY=0

if [[ -z $1 ]]; then
  echo "Please provide path"
  echo "ex: $SCRATCH/2021/06/01/00"
  exit 1
else
  DATA_PATH=$1	
  echo "Using $DATA_PATH"
fi


module load conda
conda activate py38
#Calc daily mean for all files in path
if [ $DAILY == 1 ]; then
 python calc_means.py -data_path $DATA_PATH -daily_mean
fi

