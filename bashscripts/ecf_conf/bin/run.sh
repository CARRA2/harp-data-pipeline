#!/usr/bin/env bash

if [ -z $1 ]; then
  echo "Please provide period in format YYYYMM"
  echo ">>>> TODO: if given a shorter length like YYYY, loop over all months in .sh scripts"
exit 1
  else
  PERIOD=$1
fi
# For daily means I do not need much memory, so using the config "means"
#./ecfproj_start -s 200001 -c means -f

#this one considers only one period
#./ecfproj_start -f -s 200001 -c means --origin "no-ar-ce"
./ecfproj_start -f -s $PERIOD -c means -e means_$PERIOD

# for daily means for ML i need more memory so I used the config ending in means_ml
