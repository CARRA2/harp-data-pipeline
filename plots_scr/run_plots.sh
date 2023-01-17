module load conda
conda activate py38
python plot_means.py

chmod 755 *png
mv *.png $SCRATCH/mars-pull/backlog

