#!/usr/bin/env bash
source env_ecf.sh
DEF=/home/nhd/scripts/carra/carra_means/ecf_scr/suiteMeans.def
SUITE=suiteMeans
SUITE=testProd
DEF=/home/nhd/scripts/carra/carra_means/ecf_scr/$SUITE.def
module load ecflow/5.8.1
ecflow_client --load $DEF #/home/nhd/scripts/carra/test_means_ecf/suiteMeans.def
ecflow_client --begin=$SUITE #suiteMeans
