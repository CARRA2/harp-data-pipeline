#!/usr/bin/env bash

BDIR=/ec/res4/scratch/nhd/CARRA
ml python3


parse_errors()
{
for DOM in no-ar-ce no-ar-cw; do
  for F in $BDIR/$DOM/missing*_mm.txt; do
    BNAME=$(basename $F)
    readarray -d _ -t SPLIT <<<"$BNAME"
    DATE=${SPLIT[2]}
    FTYPE=${SPLIT[1]}
    LTYPE=$(basename ${SPLIT[3]} .txt)
    echo "Doing $F"
    python3 parse_errors_prod.py $F
    #echo "$DATE $FTYPE $LTYPE"
  done
done
}

gen_excel_files()
{
# this one to run the script that dumps the error in excel files
python3 dump_summary_missing_data.py --east_path $BDIR/no-ar-ce/mars_calls
python3 dump_summary_missing_data.py --west_path $BDIR/no-ar-cw/mars_calls
}

gen_excel_files
exit
parse_errors
