module load conda
conda activate py38
python plot_means.py

chmod 755 *png
mv *.png $SCRATCH/mars-pull/backlog
echo "Moved all pngs to $SCRATCH/mars-pull/backlog"

# Plot the min/max variables
#/ec/res4/scratch/nhd/mars-pull/backlog/no-ar-ce/2022/02/daily_mean_no-ar-ce_fc_sfc_20220201.grib
