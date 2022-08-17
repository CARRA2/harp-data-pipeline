#!/usr/bin/env bash
#SBATCH --job-name=mars_stage_3
#SBATCH --output=mars_stage_3.%j.out
#SBATCH --error=mars_stage_3.%j.err

mars << EOF

STAGE,
    DATE       = 20210701/TO/20210731,
    TIME       = 0000,
    ORIGIN     = NO-AR-CW,
    STEP       = ALL,
    LEVELIST   = 2/1,
    PARAM      = 260199,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = SOL,
    TYPE       = AN/FC,
    STREAM     = OPER
EOF
