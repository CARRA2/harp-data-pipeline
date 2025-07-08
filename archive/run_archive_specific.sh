#!/bin/bash
 
module load python3
module load ecmwf-toolbox

YEAR=1997
ORIGIN=no-ar-ce

for MONTH in $(seq -w 10 12); do
    PERIOD=${YEAR}${MONTH}
    
    # Get last day of month
    LAST_DAY=$(cal $MONTH $YEAR | awk 'NF {DAYS = $NF} END {print DAYS}')
    
    # Archive specific days
    #./carra_archive.py $PERIOD $ORIGIN --frequency daily --ftype fc --ltype sfc --days 01-30 #--dry-run
    ./carra_archive.py $PERIOD $ORIGIN --frequency monthly --ftype fc --ltype sfc #--days 01-30 #--dry-run
done
