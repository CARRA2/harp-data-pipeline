#!/usr/bin/env bash
module load conda
#conda activate py38
conda activate dataviz

#python plot_means.py

for Y in 2020 2021 2022; do
for M in $(seq -w 1 12); do
  python compare_means.py $Y $M
done
done
chmod 755 *png
#mv *.png $SCRATCH/mars-pull/backlog
#echo "Moved all pngs to $SCRATCH/mars-pull/backlog"

# Plot the min/max variables
#/ec/res4/scratch/nhd/mars-pull/backlog/no-ar-ce/2022/02/daily_mean_no-ar-ce_fc_sfc_20220201.grib
