#!/usr/bin/env bash

# Change headers

source env.sh
source load_eccodes.sh

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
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
fi


YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}
WRK=$MEANS_OUTPUT/$ORIGIN/$YYYY/$MM

change_headers() {
  #Change the headers
  echo "Changing all headers"
  HEAD_SCR=/home/nhd/scripts/carra/carra_means/bashscripts/rules_correct_files
  for MD in $(ls -d $HEAD_SCR/mon*); do
     cd $MD
     GET_SCR=$(ls *ksh)
     ./$GET_SCR $PERIOD $ORIGIN
     cd -
  done

  for DD in $(ls -d $HEAD_SCR/dai*); do
     cd $DD
     GET_SCR=$(ls *ksh)
     ./$GET_SCR $PERIOD $ORIGIN
     cd -
  done
}


echo "Checking the modules loaded"
module list
echo "Doing the processing"
#NOTE: These does not seem to work on its own when submitted through sbatch
change_headers
