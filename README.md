## scripts for the CARRA means calculations
These scripts are meant to be run in the BOND machine

### src
source code for grib_mean 

### mars_scr
MARS scripts

## ecf_scr
Scripts to create suites for ecflow
Note that the ecflow libs are not available in the
standard python3 module. Use a conda installation
before using. conda env included here
To install do:
```
module load conda
conda env create --file=./conda_env_ecf.yml
conda activate py38
```
Unload the environment before running ecflow,
since otherwise it will try to call the ecflow installation
inside conda

## bashscripts
Soren scripts to pull out data from mars and calculate the means.
Idea is further extended in the `mars_scr` folder below

## mars_scr
Scripts to extract the data from MARS. The calls are based on examples
from the production archiving (in files `20220415_??_archive`).
-  `create_mars_stage.sh`
   creates and submits a MARS script to do the staging for a given period and origin
   Example: `./create_mars_stage.sh 20210601 20210630 NO-AR-CW`
   Note that the working path is currently hard coded in the script

-  `arxiv_ex_to_mars.sh`
   creates and submits data extraction scripts from MARS for all the
   variables in the examples in `20220415_??_archive`. It works for a given day
   Example: `./create_mars_stage.sh 20210601 NO-AR-CW`
   Note that the working path is currently hard coded in the script

-  `call_split_grib_filter.py`
   Splits the data extracted using `arxiv_ex_to_mars.sh` into separate
   files for each variable and level type (producing 71 files).
   The original files extracted in step 2 are deleted (but this can be controlled
   by setting some extra flags in the script).
   Example: `python call_split_grib_filter.py 20210601 data_path (without the date included)`


## means_scr
Script to do the calculation of the mean

## cds_examples
Example script to extract data from CDS (maybe not the same availability as in the MARS archive)
