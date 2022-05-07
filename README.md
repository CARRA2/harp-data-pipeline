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
