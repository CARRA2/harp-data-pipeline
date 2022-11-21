#!/usr/bin/env bash
#SBATCH --job-name=mars_ret_2
#SBATCH --output=mars_ret_2.%j.out
#SBATCH --output=mars_ret_2.%j.out

mars << EOF 
 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    PARAM      = 31/33/34/134/151/165/166/167/172/173/207/235/3020/3073/3074/3075/174008/228002/228141/228164/260057/260107/260108/260242/260260/260430/260509,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = SFC,
    TYPE       = AN,
    STREAM     = OPER,
    TARGET  =  "AN_SFC_[PARAM]_{YYYYMM}_{HH}.grb"

retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = 1/2/3/4/5/6/9/12/15/18/21/24/27/30,
    PARAM      = 31/33/34/134/146/147/151/165/166/167/169/175/176/177/201/202/207/235/3020/3073/3074/3075/174008/228141/228164/228228/260057/260107/260108/260242/260259/260260/260264/260430/260509,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = SFC,
    TYPE       = FC,
    STREAM     = OPER,
    TARGET  =  "FC_SFC_[PARAM]_{YYYYMM}_{HH}.grb"

EOF
