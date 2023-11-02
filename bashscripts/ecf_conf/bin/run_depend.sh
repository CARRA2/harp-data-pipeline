#!/usr/bin/env bash
#SBATCH --mem-per-cpu=8GB
#SBATCH --time=1:00:00

if [ -z $1 ]; then
  echo "Please provide period in format YYYYMM"
  echo "This calls script based on the completion of previous"
  echo "suite (ie, if 200612 is called it will wait for 200611, etc"
exit 1
  else
  PERIOD=$1
fi
MM=${PERIOD:4:2}
YYYY=${PERIOD:0:4}
if [ $MM == 01 ]; then
  MM_PREV=12
  YYYY=$(expr $YYYY - 1)
else
  MM_PREV=$(expr $MM - 1)
  MM_PREV=$(printf '%02d' $MM_PREV)
fi
export PREV_PERIOD=${YYYY}${MM_PREV}
export USE_EXTERNAL=1
export EXP_DEP=means_$PREV_PERIOD
echo "Creating families for means_$PERIOD depending on means_$PREV_PERIOD"
./ecfproj_start -f -s $PERIOD -c means -e means_$PERIOD
