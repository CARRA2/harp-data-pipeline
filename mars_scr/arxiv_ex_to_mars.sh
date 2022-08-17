#!/usr/bin/env bash
# create templates for mars calls based on archiving examples
# Uses the examples from day 220220415
counter=0
YYYYMMDD=20210601
ORIGIN=NO-AR-CW
SUBMIT=1
BASEDIR=/ec/res4/scratch/nhd/mars-pull

if [[ -z $y ]] && [[ -z $2 ]] && [[ -z $3 ]]; then
	echo "Please provide date and origin"
        echo "Example 20210601  NO-AR-CW"
	echo "Note: path to store data hardcoded as $BASEDIR (further expanded with origin/yyyy/mm/dd/hh"
        exit 1
else
        YYYYMMDD=$1
        ORIGIN=$2
fi


YYYY=`echo $YYYYMMDD | awk '{print substr($1,1,4)}'`
MM=`echo $YYYYMMDD | awk '{print substr($1,5,2)}'`
DD=`echo $YYYYMMDD | awk '{print substr($1,7,2)}'`
DESTDIR=$BASEDIR/$ORIGIN/${YYYY}/${MM}/${DD}
[ ! -d $DESTDIR ] && mkdir -p $DESTDIR
echo "Destination directory $DESTDIR"
for FILE in `ls 2022*`; do
   HH=`echo $FILE | awk '{print substr($1,10,2)}'`
   [ ! -d $DESTDIR/$HH ] && mkdir -p $DESTDIR/$HH
   MARSSCR=$DESTDIR/$HH/mars_${YYYYMMDD}_${HH}.sh
   #long awk that does the following:
   # 1. add "mars EOF <<" only in the first line
   # 2. print EOF only at the end 
   # 3. Replace line with STREAM by TARGET = {TARGETFILE} (to be changed later below)
   # 4. Add retrieve in the line with EXPECT plus carriage return
   # 5. Replace hard coded date 20220415 by YYYYMMDD variable and replace NO-AR-WC by ORIGIN
   # 6. Remove empty lines
   # 7. Replace EXPECT by nothing
   # 8. Remove line 130 (which is empty)
    awk -F'archive' 'BEGIN {print "mars << EOF \n retrieve,"} {print $1 } END {print "EOF"}' $FILE | sed 's/.*STREAM.*/&\n    TARGET  =  {TARGETFILE}/'| sed 's/.*EXPECT.*/&\n retrieve,/' | sed "s/20220415/${YYYYMMDD}/g;s/NO-AR-CW/${ORIGIN}/g" | sed '/^$/d' | sed '/EXPECT/d' | sed '130,130d' > $MARSSCR
    #let counter++

done

HL=HL_${YYYYMMDD}
ML=ML_${YYYYMMDD}
PL=PL_${YYYYMMDD}
SFC=SFC_${YYYYMMDD}
SOL=SOL_${YYYYMMDD}

# Do the target file replacement afterwards
#for FILE in `ls mars_*`; do
for HH in `seq -w 0 3 21`; do
cd $DESTDIR/$HH
[ ! -d $DESTDIR/$HH ] && mkdir -p $DESTDIR/$HH
sed -i "14s/{TARGETFILE}/AN_${HL}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "27s/{TARGETFILE}/AN_${ML}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "40s/{TARGETFILE}/AN_${PL}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "52s/{TARGETFILE}/AN_${SFC}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "65s/{TARGETFILE}/AN_${SOL}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "78s/{TARGETFILE}/FC_${HL}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "91s/{TARGETFILE}/FC_${ML}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "104s/{TARGETFILE}/FC_${PL}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "116s/{TARGETFILE}/FC_${SFC}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
sed -i "129s/{TARGETFILE}/FC_${SOL}_${HH}.grb/" mars_${YYYYMMDD}_${HH}.sh
done

#Add the header, submit slurm job
for HH in `seq -w 0 3 21`; do
#for FILE in `ls mars_${YYYYMMDD}*.sh`; do
  cd $DESTDIR/$HH
  FILE=mars_${YYYYMMDD}_${HH}.sh
 sed '1 i\#!/usr/bin/env bash\' $FILE | sed '2 i\#SBATCH --job-name=mars_pull\' | sed '3 i\#SBATCH --output=mars_pull.%j.out\' | sed '4 i\#SBATCH --output=mars_pull.%j.out\' > tmp.txt
 mv tmp.txt $FILE
 if [ $SUBMIT == 1 ]; then
   echo "Submitting script $FILE in $PWD"	 
   sbatch $FILE
 fi
done

