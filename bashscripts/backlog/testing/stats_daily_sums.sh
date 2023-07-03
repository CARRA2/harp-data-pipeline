#!/usr/bin/env bash
ml ecmwf-toolbox
EXPECTED="(yd_12_18 - yd_12_12) + (td_00_18 - td_00_06) + (td_12_12 - td_12_06)"
sname="tp"
for dd in $(seq -w 1 31); do
date=202301${dd}
echo "------------------------------------------------------"
#for F in /ec/res4/scratch/nhd/mars-pull/tests/no-ar-cw/2023/01/diffs_$date/*.grib2; do
for F in /ec/res4/scratch/nhd/mars-pull/tests/no-ar-cw/2023/01/diffs_$date/tp_no-ar-cw_fc_sfc_$date*.grib2; do
BN=$(basename $F)
echo "maxima $date"
grib_get -F "%.6f" -p maximum -w shortName=$sname $F
echo "------------------------------------------------------"
echo "minima $date"
grib_get -F "%.6f" -p minimum -w shortName=$sname $F
MAX=$(grib_get -F "%.6f" -p maximum -w shortName=$sname $F)
MIN=$(grib_get -F "%.6f" -p minimum -w shortName=$sname $F)
#echo $EXPECTED
#echo "Min and max of for $date in $BN: ($MIN,$MAX)"
done
done

