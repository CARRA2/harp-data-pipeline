#!/usr/bin/env bash
source env.sh
module load ecflow/5.8.1
ecflow_client --load /home/nhd/scripts/carra/test_means_ecf/suiteMeans.def
ecflow_client --begin=suiteMeans
