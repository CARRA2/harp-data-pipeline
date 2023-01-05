# scripts to calculate daily, monthly means and accumulations for the backlog

For the instantaneous variables they use mostly an files, except
for a few sfc parameters only found on fc files
All the scripts that start with carra_mean calculate DAILY means (except for one that calculate accumulations)
All the carra_mean scripts produce ONE file, EXCEPT the one ending in split

## Daily means
- carra_mean_an_insta_pl.sh: daily means for pl variables, instantaneous
- carra_mean_an_insta_ml.sh: daily means for ml variables, instantanoues. Originally carra_mean_an_insta_m.sh BUT the files were too largre to process, so now splitting output in one.
- carra_mean_an_insta_sol.sh
- carra_mean_an_insta_sfc.sh
- carra_mean_an_insta_hl.sh
- carra_mean_fc_sum.sh: calculates
- carra_mean_fc_insta_sfc.sh


## monthly means

##

## Usage:
Submit all daily means using
submit_daily_means

Calculate monthly means using:

