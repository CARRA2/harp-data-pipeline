#!/bin/bash
#SBATCH --job-name=means_day
#SBATCH --qos=nf
#SBATCH --output=means-%j.out
#SBATCH --error=means-%j.err
#SBATCH --mem-per-cpu=40000


BIN=/home/nhd/scripts/carra/carra_means/src/grib_mean.x
module load conda
conda activate py38

DATA_PATH=/ec/res4/scratch/nhd/carra_tu_mock_data/hm_home
DOMAIN=carra_NE_TU
DTG=2022063000

python calc_means_backlog.py -data_path /ec/res4/scratch/nhd/mars-pull -domain no-ar-ce -period 202106
