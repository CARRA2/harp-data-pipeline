#!/usr/bin/env bash

if [ -z $1 ]; then
  echo "Please provide period in format YYYYMM"
  echo ">>>> TODO: if given a shorter length like YYYY, loop over all months in .sh scripts"
  echo "Additional option: give second argument as hours of the day if"
  echo "./ecfproj_start is calling create_suite_timed.py "
  echo "Use 0000 to start straight away"
exit 1
  else
  PERIOD=$1
  HHMM=$2
fi
# For daily means I do not need much memory, so using the config "means"
#./ecfproj_start -s 200001 -c means -f

#this one considers only one period
#./ecfproj_start -f -s 200001 -c means --origin "no-ar-ce"
#export HHMM="2350"
if [ -z $HHMM ]; then 
echo "Running standard suite"
./ecfproj_start -f -s $PERIOD -c means -e means_$PERIOD
exit 0
fi

if [ -n $2 ]; then
echo "Running timed suite. Setting up here HHMM=$HHMM"
export USE_TIMED=1
export HHMM=$2
./ecfproj_start -f -s $PERIOD -c means -e means_$PERIOD
exit 0
fi

# for daily means for ML i need more memory so I used the config ending in means_ml
