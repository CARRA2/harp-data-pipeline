#!/usr/bin/env bash

# Create the suite definition file `suiteName.def` 
#IMPORTANT: I am using the conda environment for ecf,
# just because the python3 installation does not include ecflow!
# Do not mix with the ecflow modules
if [ -z $1 ]; then
 SUITE="testProd"
 STYPE=back
 echo "Harcoded: $SUITE of type $STYPE"
else
 SUITE=$1
 STYPE=$2
 echo "Suite from CLI: $SUITE of type $STYPE"
fi
echo "Creating definition file for $SUITE"
source env_ecf.sh
module load conda
conda activate ec
echo "Deleting previous suite $SUITE if it exists"
[ -d $SUITE ] && rm -rf ./$SUITE
#python ./create_suite_example.py

#For production
#python ./create_suite.py  -suite $SUITE -prod -use_troika

# For backlog
[ $STYPE == "back" ] && python ./create_suite.py  -suite $SUITE -back
[ $STYPE == "prod" ] && python ./create_suite.py  -suite $SUITE -prod
conda deactivate
module unload conda
