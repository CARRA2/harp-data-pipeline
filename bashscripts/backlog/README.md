# daily and monthly means for tha backlog

This directory contains all the scripts to calculate daily, monthly means and accumulations for the backlog.
The data is retrieved from mars and some calculations are done directly in mars (for example for the accumulated variables).

For the instantaneous variables they use mostly `an` files, except
for a few sfc parameters only found on fc files (only 2 parameters).

All the scripts that start with carra_mean calculate DAILY means (except for one that calculate accumulations)

All the carra_mean scripts produce ONE file per day, EXCEPT the one for ml. This one produces
a file per parameter per day. These are later merged in one file when the monthly mean is produced.

## Daily means
- daily_mean_an_insta_pl.sh: daily means for pl variables, instantaneous. All from an files.
- daily_mean_an_insta_ml.sh: daily means for ml variables, instantaneous.  All from an files.
- daily_mean_an_insta_sol.sh: daily means for sol variables, instantaneous. All from an files.
- daily_mean_an_insta_sfc.sh:  daily means for sfc variables, instantaneous. All from an files.
- daily_mean_an_insta_hl.sh: daily means for hl variables, instantaneous. All from an files.
- carra_mean_fc_insta_sfc.sh: daily means for sfc variables, instantaneous. All from fc files. Only 2 parameters here.
- daily_sum_fc_accum.sh: daily sums of the accumulated variables. All from fc files.


## monthly means
- monthly_means_insta_accum.sh: calculates monthly means for all daily means and accumulated variables. Only for hl,pl,sfc and sol, plus accumulated on sfc levels. 
- monthly_means_insta_ml.sh: calculates monthly means for ml levels. Merges all daily means in one file.

## Usage:
Submit all daily means using
```
./submit_daily_means period (in format yyyymm)
```

Calculate monthly means using:

```
./submit_mothly_means period (in format yyyymm)
```
