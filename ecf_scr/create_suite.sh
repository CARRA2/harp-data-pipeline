#!/usr/bin/env bash

# Create the suite definition file `suiteName.def` 
#IMPORTANT: I am using the conda environment for ecf,
# just because the python3 installation does not include ecflow!
# Do not mix with the ecflow modules
cli_old()
{
if [ -z $1 ]; then
 SUITE="testProd"
 STYPE=back
 echo "Harcoded: $SUITE of type $STYPE"
else
 SUITE=$1
 STYPE=$2
 echo "Suite from CLI: $SUITE of type $STYPE"
fi
}

if [ -z $1 ]; then
  echo "Please provide name of the suite and period"
  exit 1
else
  SUITE=$1
  PERIOD=$2
fi
echo "Creating definition file for $SUITE"
source env_ecf.sh
module load conda
conda activate ec

echo "Deleting previous suite $SUITE if it exists"
[ -d $SUITE ] && rm -rf ./$SUITE
export CARRA_PERIOD=$PERIOD
python ./create_suite_for_backlog.py -suite $SUITE
#---------------------------------
conda deactivate
module unload conda
exit 0

#python ./create_suite_example.py
#For production
#python ./create_suite.py  -suite $SUITE -prod -use_troika

# For backlog
#[ $STYPE == "back" ] && python ./create_suite.py  -suite $SUITE -back
#[ $STYPE == "prod" ] && python ./create_suite.py  -suite $SUITE -prod
