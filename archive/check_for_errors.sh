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
done
