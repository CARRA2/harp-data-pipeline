#!/bin/bash
#SBATCH --job-name=means_day
#SBATCH --qos=nf
#SBATCH --output=means-%j.out
#SBATCH --error=means-%j.err
#SBATCH --mem-per-cpu=40000

module load conda
conda activate py38
DATA=$SCRATCH/mars-pull/backlog
PERIOD=202106
DOMAIN=no-ar-cw
#Calculates the means for the instantaneous quantities
python calc_means_backlog.py -data_path $DATA -domain $DOMAIN -period $PERIOD

#Calculates the means for the accumulated quantities
./accum_params_backlog.sh $PERIOD $DOMAIN

