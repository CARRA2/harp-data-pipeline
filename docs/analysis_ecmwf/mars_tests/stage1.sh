#!/usr/bin/env bash
#SBATCH --job-name=mars_stage_1
#SBATCH --output=mars_stage_1.%j.out
#SBATCH --error=mars_stage_1.%j.err

mars << EOF

STAGE,
    DATE       = 20210701/TO/20210731,
    TIME       = 0000,
    ORIGIN     = NO-AR-CW,
    STEP       = ALL,
    LEVELIST   = ALL,
    PARAM      = ALL,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = HL/PL/ML,
    TYPE       = AN/FC,
    STREAM     = OPER
EOF
