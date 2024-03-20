#Some selected parameters
#This file is sourced by all of them

#some functions I use for the dates. Copy locally if needed
source $HOME/bin/utils.sh

# set the account for SBUs
# dkhirlam for DMI
# c3srra for CARRA TU 
export SBU_CARRA_MEANS="dkhirlam"

# Number of levels for each type. Not including SFC for obvious reasons
export N_ML=65
export N_PL=23
export N_HL=11
export N_SOL=2


#for daily_mean_an_insta_sfc.sh
export CARRA_PAR_AN_SFC="235/167/228141/260260/207"
export CARRA_PAR_AN_SFC="167" #only 2m temperature

#for daily_mean_fc_insta_sfc.sh
# Note that these are done differently than the rest.
# This list affects the staging only. The variables
# are extracted separately in the script. This is because most of them are min or max
# and the script calculates min or max of the variable over the whole day directly on mars.
# Only the variable 260015 (ptype) is excluded from the calculation
export CARRA_PAR_FC_SFC="49/201/202/260646/260647/260015"

#for daily_sum_fc_accum_sfc.sh
export CARRA_PAR_FC_ACC="228228/260259/235071/174008/260430/147"

# Set the first part of destination directory
export MEANS_OUTPUT=$SCRATCH/mars-pull/selected/anna_ruth

