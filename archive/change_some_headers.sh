#!/usr/bin/env bash

# Change headers
# Only selected ones

source env.sh
source load_eccodes.sh

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=12:00:00
#SBATCH --account=$SBU_CARRA_MEANS

if [ -z $1 ]; then
  echo "Please privide 2 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  echo "DO NOT SUBMIT AS sbatch script, as it might fail for some reason"
  echo "Short process. Should last a few minutes at the most"
  exit
else
  PERIOD=$1
  ORIGIN=$2
  LEVEL=$3
fi





YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}
WRK=$MEANS_OUTPUT/$ORIGIN/$YYYY/$MM
HEAD_SCR=/perm/nhx/CARRA_means/carra_means/bashscripts/rules_correct_files

change_monthly_sums() {
  echo "Changing daysums monthly"
  cd $HEAD_SCR
  cd monthly_daysum_fc
  ./grb_head_chng_monthly_daysum_fc.ksh $PERIOD $ORIGIN
  cd -
}

change_monthly_an() {
  echo "Changing AN monthly headers for ALL LEVELS"
  cd $HEAD_SCR
  cd monthly_mean_an
  ./grb_head_chng_monthly_mean_an.ksh $PERIOD $ORIGIN
  cd -

}

change_monthly_fc() {
  cd $HEAD_SCR
  echo "Changing fc monthly"
  cd monthly_mean_fc
  ./grb_head_chng_monthly_mean_fc.ksh $PERIOD $ORIGIN
  cd -

}

change_monthly_mm() {
  cd $HEAD_SCR
  echo "Changing  minmax monthly"
  cd monthly_minmax_fc
  ./grb_head_chng_monthly_minmax_fc.ksh $PERIOD $ORIGIN
  cd -
}

change_daily_an() {
  cd $HEAD_SCR
if [ -z $LEVEL ]; then
  cd daily_mean_an
  echo "Changing all daily headers for an"
  for LEVEL in sfc hl ml pl sol; do
    ./grb_head_chng_daily_mean_an.ksh $PERIOD $ORIGIN $LEVEL
  done
  cd -
else
  echo "Changing only AN SFC"
  cd daily_mean_an
  ./grb_head_chng_daily_mean_an.ksh $PERIOD $ORIGIN $LEVEL
  cd -
  exit 0
fi

}

change_daily_fc() {
cd $HEAD_SCR
cd daily_mean_fc
./grb_head_chng_daily_mean_fc.ksh $PERIOD $ORIGIN
cd -
}

change_daily_mm() {
cd $HEAD_SCR
cd daily_minmax_fc
./grb_head_chng_daily_minmax_fc.ksh $PERIOD $ORIGIN
cd -
}

change_daily_sums() {
cd $HEAD_SCR
cd daily_sum_fc
./grb_head_chng_daily_sum_fc.ksh $PERIOD $ORIGIN
cd -
}


echo "Doing the processing"
change_daily_an
change_daily_mm
change_daily_sums
change_daily_fc

change_monthly_an
change_monthly_mm
change_monthly_sums
change_monthly_fc
