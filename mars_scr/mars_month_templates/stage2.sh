#!/usr/bin/env bash
#SBATCH --job-name=mars_stage_2
#SBATCH --output=mars_stage_2.%j.out
#SBATCH --error=mars_stage_2.%j.err
#SBATCH --account=c3srra

mars << EOF

STAGE,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = ALL,
    LEVELIST   = ALL,
    PARAM      = 31/33/34/134/146/147/151/165/166/167/169/175/176/177/201/202/207/235/3020/3073/3074/3075/174008/228141/228164/228228/260057/260107/260108/260242/260259/260260/260264/260430/260509,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = SFC,
    TYPE       = AN/FC,
    STREAM     = OPER
EOF
