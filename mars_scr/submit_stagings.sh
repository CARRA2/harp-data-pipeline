#!/usr/bin/env bash
# create staging templates from mars monthly templates
# Uses the templates under mars_month_templates

BASEDIR=/ec/res4/scratch/nhd/mars-pull/backlog
TEMPLATES=mars_month_templates

#if [[ -z $y ]] && [[ -z $2 ]] && [[ -z $3 ]]; then
if [[ -z $y ]] && [[ -z $2 ]]; then
        echo "Please provide year-month, and domain"
        echo "Example: 202106 no-ar-cw"
        echo "Note: path to store data hardcoded as $BASEDIR (further expanded with origin/yyyy/mm/"
        exit 1
else
        YYYYMM=$1
        ORIGIN=$2
fi

# function to select final day of the month
function sel_maxday()
{
  if [ -z $MM ]; then echo "Function sel_maxday requires month argument (2 digits format, MM)"; exit 1; fi
    case ${MM} in
          01|03|05|07|08|10|12) MAXDAY="31";;
          04|06|09|11) MAXDAY="30";;
          02) MAXDAY="28";;
    esac
    if [ `expr ${YYYY} % 4` -eq 0      ];
        then
          if [ $MAXDAY -eq 28      ] ; then
            MAXDAY=29
          fi
    fi
}


CWD=$PWD
YYYY=`echo $YYYYMM | awk '{print substr($1,1,4)}'`
MM=`echo $YYYYMM | awk '{print substr($1,5,2)}'`
DESTDIR=$BASEDIR/$ORIGIN/${YYYY}/${MM} #/${DD}/${HH}
DATE1=${YYYY}${MM}01
sel_maxday
DATE2=${YYYY}${MM}${MAXDAY}
#HHHH=${HH}00
HHHH=0000/0300/0600/0900/1200/1500/1800/2100

[ ! -d $DESTDIR ] && mkdir -p $DESTDIR
echo "Destination directory $DESTDIR"
for FILE in stage1.sh stage2.sh stage3.sh; do
sed "s#{DATE1}#${DATE1}#g;s#{DATE2}#${DATE2}#g;s#{TIME}#${HHHH}#g;s#{DOMAIN}#${ORIGIN}#g" $TEMPLATES/$FILE > $DESTDIR/$FILE
cd $DESTDIR
sbatch $FILE
cd -
done
