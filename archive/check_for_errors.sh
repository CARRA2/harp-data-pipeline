#!/usr/bin/env bash

for SL in slurm*; do
PROC=$(awk '/ECMWF-INFO -sbatch.*--positional=/ { 
    if (match($0, /--positional=\[([^]]+)/, m)) { 
        num = split(m[1], arr, /,\s*/); 
        if (num >= 2) { 
            gsub(/\047/, "", arr[num-1]); 
            gsub(/\047/, "", arr[num]); 
            print arr[num-1], arr[num] 
        } 
    } 
}' $SL)
OUT=$(grep "o such file or direct" $SL 2>&1)
if [ -n "$OUT" ]; then
	FILE=$(echo $PROC | tr ' ' '_')_errors.txt
        echo "Errors for: $PROC" > ${FILE}
	echo "------------------------------------" >> ${FILE}
        echo "$OUT" >> ${FILE}
	echo "------------------------------------" >> ${FILE}
fi

FILE=$(echo $PROC | tr ' ' '_')_headers_trouble.txt
OUT_PARAM=$(grep "Could not match PARAM" $SL 2>&1)
if [ -n "$OUT_PARAM" ]; then
        FILE=$(echo $PROC | tr ' ' '_')_headers_trouble.txt
        echo "MISSING PARAMETERS for: $PROC" > ${FILE}
        echo "------------------------------------" >> ${FILE}
        echo "$OUT_PARAM" >> ${FILE}
        echo "------------------------------------" >> ${FILE}
fi

done
