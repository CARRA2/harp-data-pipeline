#!/bin/bash
 
module load python3
module load ecmwf-toolbox

YEAR=2001
ORIGIN=no-ar-ce

#for MONTH in $(seq -w 01 02); do
for MONTH in 08; do
    PERIOD=${YEAR}${MONTH}
    
    # Get last day of month
    LAST_DAY=$(cal $MONTH $YEAR | awk 'NF {DAYS = $NF} END {print DAYS}')
    
    # Archive specific days
    #./carra_archive.py $PERIOD $ORIGIN --frequency daily --ftype an --ltype sol --days 01-31 #--dry-run
    #./carra_archive.py $PERIOD $ORIGIN --frequency daily --ftype fc --ltype sfc --days 01-31 #--dry-run
    ./carra_archive.py $PERIOD $ORIGIN --frequency monthly --ftype an --ltype sol  #--days 01-30 #--dry-run
    #./carra_archive.py $PERIOD $ORIGIN --frequency daily --ftype fc --ltype sfc --days 13-14 #01-31 #--dry-run
done
