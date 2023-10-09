#!/usr/bin/env bash

# For daily means I do not need much memory, so using the config "means"
#./ecfproj_start -s 200001 -c means -f
#./ecfproj_start -f -s 200001 -c means --origin "no-ar-ce"
./ecfproj_start -f -s 200004 -c means -e means_2000

# for daily means for ML i need more memory so I used the config ending in means_ml
