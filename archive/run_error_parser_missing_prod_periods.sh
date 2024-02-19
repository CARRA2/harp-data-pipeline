#!/usr/bin/env bash

ml python3
BDIR=/ec/res4/scratch/nhd/CARRA
#for DOM in no-ar-ce no-ar-cw; do
for DOM in no-ar-ce; do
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
