#!/usr/bin/env bash
#SBATCH --job-name=mars_ret_3
#SBATCH --output=mars_ret_3.%j.out
#SBATCH --output=mars_ret_3.%j.out

mars << EOF 
 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    LEVELIST   = 2/1,
    PARAM      = 260199,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = SOL,
    TYPE       = AN,
    STREAM     = OPER,
    TARGET  =  "AN_SOL_[PARAM]_{YYYYMM}_{HH}.grb"

retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = 1/2/3/4/5/6/9/12/15/18/21/24/27/30,
    LEVELIST   = 2/1,
    PARAM      = 260199,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = SOL,
    TYPE       = FC,
    STREAM     = OPER,
    TARGET  =  "FC_SOL_[PARAM]_{YYYYMM}_{HH}.grb"

EOF
