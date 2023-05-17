#!/usr/bin/env bash
#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --error=log-%j.err
#SBATCH --output=log-%j.out
#SBATCH --job-name=run_scr

ml conda
conda activate danrapp
python calc_means_carra.py
