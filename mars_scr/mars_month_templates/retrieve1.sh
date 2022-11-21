#!/usr/bin/env bash
#SBATCH --job-name=mars_ret_1
#SBATCH --output=mars_ret_1.%j.out
#SBATCH --output=mars_ret_1.%j.out

mars << EOF 
 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    LEVELIST   = 500/400/300/250/200/150/100/75/50/30/15,
    PARAM      = 10/54/130/157/246/247/3031,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = HL,
    TYPE       = AN,
    STREAM     = OPER,
    TARGET  =  "AN_HL_[PARAM]_{YYYYMM}_{HH}.grb"

 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    LEVELIST   = 65/64/63/62/61/60/59/58/57/56/55/54/53/52/51/50/49/48/47/46/45/44/43/42/41/40/39/38/37/36/35/34/33/32/31/30/29/28/27/26/25/24/23/22/21/20/19/18/17/16/15/14/13/12/11/10/9/8/7/6/5/4/3/2/1,
    PARAM      = 75/76/130/131/132/133/246/247/260028/260155/260257,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = ML,
    TYPE       = AN,
    STREAM     = OPER,
    TARGET  =  "AN_ML_[PARAM]_{YYYYMM}_{HH}.grb"

 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    LEVELIST   = 1000/950/925/900/875/850/825/800/750/700/600/500/400/300/250/200/150/100/70/50/30/20/10,
    PARAM      = 60/75/76/129/130/131/132/157/246/247/3014/260028/260238/260257,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = PL,
    TYPE       = AN,
    STREAM     = OPER,
    TARGET  =  "AN_PL_[PARAM]_{YYYYMM}_{HH}.grb"

 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = 1/2/3/4/5/6/9/12/15/18/21/24/27/30,
    LEVELIST   = 500/400/300/250/200/150/100/75/50/30/15,
    PARAM      = 10/54/130/157/246/247/3031,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = HL,
    TYPE       = FC,
    STREAM     = OPER,
    TARGET  =  "FC_HL_[PARAM]_{YYYYMM}_{HH}.grb"

 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = 1/2,
    LEVELIST   = 65/64/63/62/61/60/59/58/57/56/55/54/53/52/51/50/49/48/47/46/45/44/43/42/41/40/39/38/37/36/35/34/33/32/31/30/29/28/27/26/25/24/23/22/21/20/19/18/17/16/15/14/13/12/11/10/9/8/7/6/5/4/3/2/1,
    PARAM      = 75/76/130/131/132/133/246/247/260028/260155/260257,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = ML,
    TYPE       = FC,
    STREAM     = OPER,
    TARGET  =  "FC_ML_[PARAM]_{YYYYMM}_{HH}.grb"

 retrieve,
    DATE       = {DATE1}/TO/{DATE2},
    TIME       = {TIME},
    ORIGIN     = {DOMAIN},
    STEP       = 1/2/3/4/5/6/9/12/15/18/21/24/27/30,
    LEVELIST   = 1000/950/925/900/875/850/825/800/750/700/600/500/400/300/250/200/150/100/70/50/30/20/10,
    PARAM      = 60/75/76/129/130/131/132/157/246/247/3014/260028/260238/260257,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = PL,
    TYPE       = FC,
    STREAM     = OPER,
    TARGET  =  "FC_PL_[PARAM]_{YYYYMM}_{HH}.grb"
EOF
