# daily and monthly means for tha backlog

This directory contains all the scripts to calculate daily, monthly means and accumulations for the backlog.
The data is retrieved from mars and some calculations are done directly in mars (for example for the accumulated variables).

For the instantaneous variables they use mostly `an` files, except
for a few sfc parameters only found on fc files (only 2 parameters).

All the scripts that start with carra_mean calculate DAILY means (except for one that calculate accumulations)

All the carra_mean scripts produce ONE file per day, EXCEPT the one for ml, ending in   `_split` below. This one produces
a file per parameter per day. These are later concatenaed in one file when the monthly mean is produced.

## Daily means
- carra_mean_an_insta_pl.sh: daily means for pl variables, instantaneous
- carra_mean_an_insta_ml_split.sh: daily means for ml variables, instantaneous. Splitting in different files for processing purposes
- carra_mean_an_insta_sol.sh
- carra_mean_an_insta_sfc.sh
- carra_mean_an_insta_hl.sh
- carra_mean_fc_sum.sh: calculates ONLY sums of the accumulated variables
- carra_mean_fc_insta_sfc.sh


## monthly means

##

## Usage:
Submit all daily means using
```
./submit_daily_means period (in format yyyymm)
```

Calculate monthly means using:

