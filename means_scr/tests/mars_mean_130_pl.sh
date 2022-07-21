mars << EOF
retrieve,
    DATE       = 20210604,
    TIME       = 0000,
    ORIGIN     = NO-AR-CW,
    STEP       = 1/2/3/4/5/6/9/12/15/18/21/24/27/30,
    LEVELIST   = 1000/950/925/900/875/850/825/800/750/700/600/500/400/300/250/200/150/100/70/50/30/20/10,
    PARAM      = 130,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = PL,
    TYPE       = FC,
    STREAM     = OPER,
    FIELDSET = t
compute,
    FORMULA = "mean(t)",
    TARGET  =  MEAN_MARS_FC_PL_20210604_00.grb
EOF
