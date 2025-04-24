#Set all the parameters to be processed for each daily_mean script
#This file is sourced by all of them

#some functions I use for the dates. Copy locally if needed
source /home/nhd/bin/utils.sh


# set the account for SBUs
# dkhirlam for DMI
# c3srra for CARRA TU 
#export SBU_CARRA_MEANS="dkhirlam"
export SBU_CARRA_MEANS="c3srra"


# Number of levels for each type. Not including SFC for obvious reasons
export N_ML=65
export N_PL=23
export N_HL=11
export N_SOL=2

#for daily_mean_an_insta_hl.sh
export CARRA_PAR_AN_HL="10/54/130/157/246/247/3031"

#for daily_mean_an_insta_pl.sh
export CARRA_PAR_AN_PL="60/75/76/129/130/131/132/157/246/247/3014/260028/260238/260257"

#for daily_mean_an_insta_sol.sh
export CARRA_PAR_AN_SOL="260199/260644"

#for daily_mean_an_insta_sfc.sh
export CARRA_PAR_AN_SFC="33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/228141/228164/260057/260107/260108/260242/260260/260289/174096/260001/228032/173/260651/31/260649/174098/260650" #note: 228032 is the instantaneous "snow albedo" in the list from andras: https://confluence.ecmwf.int/display/COPSRV/Daily+and+monthly+mean+variables+in+CARRA

#for daily_mean_an_insta_ml.sh
export CARRA_PAR_AN_ML="75/76/130/131/132/133/246/247/260028/260155/260257"

#for daily_mean_fc_insta_sfc.sh
# Note that these are done differently than the rest.
# This list affects the staging part (for mars) and the counting of variables only (in count_all.sh). 
# The variables are extracted separately in the script. This is because most of them are min or max
# and the script calculates min or max of the variable over the whole day directly on mars.
# Only the variable 260015 (ptype) is excluded from the calculation
export CARRA_PAR_FC_SFC="49/201/202/260646/260647" #this variable is not really being used, only in a stagin process for the MM variables. Delete??
#export CARRA_PAR_FC_SFC_MM="49/201/202/260646/260647"
export CARRA_PAR_FC_SFC_MM="49/201/202/260646/260647" #now including 49 again in production
export CARRA_PAR_FC_SFC_IN="260015/78/79/260648/260509" #260509 is the "accumulated" albedo listed in the original documentaion by Andras: https://confluence.ecmwf.int/display/COPSRV/Daily+and+monthly+mean+variables+in+CARRA

#for daily_sum_fc_accum_sfc.sh
export CARRA_PAR_FC_ACC="228228/235015/260645/174008/260430/260259/235072/146/147/235019/235071/47/260264/176/169/210/177/175/211/178/179/235017/235018"

# Set the first path of destination directory
#export MEANS_OUTPUT=$SCRATCH/mars-pull/backlog
export MEANS_OUTPUT=/ec/res4/scratch/nhd/mars-pull/backlog

