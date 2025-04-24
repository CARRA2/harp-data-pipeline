#!/usr/bin/env bash
#SBATCH --job-name=mars_stage_1
#SBATCH --output=mars_stage_1.%j.out
#SBATCH --error=mars_stage_1.%j.err
#SBATCH --account=c3srra

mars << EOF

STAGE,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = ALL,
    LEVELIST   = ALL,
    PARAM      = ALL,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = HL/PL/ML,
    TYPE       = AN/FC,
    STREAM     = OPER
EOF
