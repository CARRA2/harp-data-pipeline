#!/usr/bin/env bash
source env_ecf.sh
DEF=/home/nhd/scripts/carra/carra_means/ecf_scr/suiteMeans.def
#SUITE=suiteMeans
if [ -z $1 ]; then
  SUITE=testProd
  echo "Hardcoded suite: $SUITE"
else
  SUITE=$1
  echo "Suite from CLI: $SUITE"
fi  
#SUITE=MM_prod
DEF=/home/nhd/scripts/carra/carra_means/ecf_scr/$SUITE.def
module load ecflow/5.8.1
ecflow_client --load $DEF #/home/nhd/scripts/carra/test_means_ecf/suiteMeans.def
ecflow_client --begin=$SUITE #suiteMeans
