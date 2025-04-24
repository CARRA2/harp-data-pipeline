#!/usr/bin/env bash
#SBATCH --job-name=mars_stage_3
#SBATCH --output=mars_stage_3.%j.out
#SBATCH --error=mars_stage_3.%j.err
#SBATCH --account=c3srra

mars << EOF

STAGE,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = ALL,
    LEVELIST   = 2/1,
    PARAM      = 260199,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = SOL,
    TYPE       = AN/FC,
    STREAM     = OPER
EOF
