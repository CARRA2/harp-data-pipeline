#!/usr/bin/env bash

# Create the suite definition file `suiteName.def` 
#IMPORTANT: I am using the conda environment for ecf,
# just because the python3 installation does not include ecflow!
# Do not mix with the ecflow modules
echo "Creating definition file"
source env_ecf.sh
module load conda
conda activate ec
#python ./create_suite_example.py
python ./create_suite.py  -suite "testProd" -prod
conda deactivate
module unload conda
