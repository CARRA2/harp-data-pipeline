#!/usr/bin/env bash
# create templates for mars calls based on archiving examples
# Uses the examples from day 220220415
counter=0
YYYYMMDD=20210601
ORIGIN=NO-AR-CW
SCRDIR=/ec/res4/scratch/nhd/mars-pull/

for FILE in `ls 2022*`; do
   TARGETFILE=mars_$counter.grb
   HH=`echo $FILE | awk '{print substr($1,10,2)}'`
   TMPFILE=mars_${YYYYMMDD}_${HH}.sh
   #long awk that does the following:
   # 1. add "mars EOF <<" only in the first line
   # 2. print EOF only at the end 
   # 3. Replace line with STREAM by TARGET = {TARGETFILE} (to be changed later below)
   # 4. Add retrieve in the line with EXPECT plus carriage return
   # 5. Replace hard coded date 20220415 by YYYYMMDD variable and replace NO-AR-WC by ORIGIN
   # 6. Remove empty lines
   # 7. Replace EXPECT by nothing
   # 8. Remove line 130 (which is empty)
    awk -F'archive' 'BEGIN {print "mars << EOF \n retrieve,"} {print $1 } END {print "EOF"}' $FILE | sed 's/.*STREAM.*/&\n    TARGET  =  {TARGETFILE}/'| sed 's/.*EXPECT.*/&\n retrieve,/' | sed "s/20220415/${YYYYMMDD}/g;s/NO-AR-CW/${ORIGIN}/g" | sed '/^$/d' | sed '/EXPECT/d' | sed '130,130d' > $TMPFILE
    #let counter++

done

HL=HL_${YYYYMMDD}.grb
ML=ML_${YYYYMMDD}.grb
PL=PL_${YYYYMMDD}.grb
SFC=SFC_${YYYYMMDD}.grb
SOIL=SOIL_${YYYYMMDD}.grb

# Do the target file replacement afterwards
for FILE in `ls mars_*`; do
sed -i "14s/{TARGETFILE}/AN_${HL}/" $FILE
sed -i "27s/{TARGETFILE}/AN_${ML}/" $FILE
sed -i "40s/{TARGETFILE}/AN_${PL}/" $FILE
sed -i "52s/{TARGETFILE}/AN_${SFC}/" $FILE
sed -i "65s/{TARGETFILE}/AN_${SOIL}/" $FILE
sed -i "78s/{TARGETFILE}/FC_${HL}/" $FILE
sed -i "91s/{TARGETFILE}/FC_${ML}/" $FILE
sed -i "104s/{TARGETFILE}/FC_${PL}/" $FILE
sed -i "116s/{TARGETFILE}/FC_${SFC}/" $FILE
sed -i "129s/{TARGETFILE}/FC_${SOIL}/" $FILE
done
#BEGIN{print "Description of the following table:"}
