#!/usr/bin/env bash
ml ecmwf-toolbox
ml cdo
ml eclib

# daily_tp_no-ar-cw_fc_sfc_20221231_12_12.grib2  daily_tp_no-ar-cw_fc_sfc_20230101_00_18.grib2  
# daily_tp_no-ar-cw_fc_sfc_20221231_12_18.grib2  daily_tp_no-ar-cw_fc_sfc_20230101_12_06.grib2  
# daily_tp_no-ar-cw_fc_sfc_20230101_00_06.grib2  daily_tp_no-ar-cw_fc_sfc_20230101_12_12.grib2
# compute, formula="(yd_12_18 - yd_12_12) + (td_00_18 - td_00_06) + (td_12_12 - td_12_06)",
for dd in $(seq -w 1 31); do
date=202301${dd}
DIR=/ec/res4/scratch/nhd/mars-pull/tests/no-ar-cw/2023/01/diffs_$date
add_list=()
OUT=/ec/res4/scratch/nhd/mars-pull/tests/no-ar-cw/2023/01/diffs_${date}/sum_${date}_cdo.grib2
for F in /ec/res4/scratch/nhd/mars-pull/tests/no-ar-cw/2023/01/diffs_$date/*.grib2; do
add_files+=("$F") # this creates the whole string for all the input files
done
diff1=$DIR/diff1.grib2
diff2=$DIR/diff2.grib2
diff3=$DIR/diff3.grib2
ydat=$(newdate -D $date -1)
cdo sub $DIR/daily_tp_no-ar-cw_fc_sfc_${ydat}_12_18.grib2 $DIR/daily_tp_no-ar-cw_fc_sfc_${ydat}_12_12.grib2 $diff1
cdo sub $DIR/daily_tp_no-ar-cw_fc_sfc_${date}_00_18.grib2 $DIR/daily_tp_no-ar-cw_fc_sfc_${date}_00_06.grib2 $diff2
cdo sub $DIR/daily_tp_no-ar-cw_fc_sfc_${date}_12_12.grib2 $DIR/daily_tp_no-ar-cw_fc_sfc_${date}_12_06.grib2 $diff3
cdo enssum $diff1 $diff2 $diff3 $OUT
echo "Done with CDO"
grib_get -F "%.6f" -p minimum /ec/res4/scratch/nhd/mars-pull/tests/no-ar-cw/2023/01/diffs_20230101/sum_${date}_cdo.grib2
grib_get -F "%.6f" -p maximum /ec/res4/scratch/nhd/mars-pull/tests/no-ar-cw/2023/01/diffs_20230101/sum_${date}_cdo.grib2
echo "Done with MARS"
grib_get -F "%.6f" -p minimum -w shortName="tp" /ec/res4/scratch/nhd/mars-pull/backlog/no-ar-cw/2023/01/daily_sum_no-ar-cw_fc_sfc_${date}.grib2
grib_get -F "%.6f" -p maximum -w shortName="tp" /ec/res4/scratch/nhd/mars-pull/backlog/no-ar-cw/2023/01/daily_sum_no-ar-cw_fc_sfc_${date}.grib2
exit 
#cdo enssum 
done

