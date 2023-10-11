#!/usr/bin/env bash

PERIOD=200008
# For daily means I do not need much memory, so using the config "means"
#./ecfproj_start -s 200001 -c means -f

#this one considers only one period
#./ecfproj_start -f -s 200001 -c means --origin "no-ar-ce"
./ecfproj_start -f -s $PERIOD -c means -e means_$PERIOD

# for daily means for ML i need more memory so I used the config ending in means_ml
