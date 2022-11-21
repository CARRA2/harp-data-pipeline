#!/usr/bin/env bash
# create templates from mars monthly templates
# Uses the templates under mars_month_templates

BASEDIR=/ec/res4/scratch/nhd/mars-pull
TEMPLATES=mars_month_templates

if [[ -z $y ]] && [[ -z $2 ]] && [[ -z $3 ]]; then
        echo "Please provide year-month, forecast cycle and domain"
        echo "Example 202106 00 NO-AR-CW"
        echo "Note: path to store data hardcoded as $BASEDIR (further expanded with origin/yyyy/mm/dd/hh"
	echo "To do all cycles use ALL instead of 2 digits: 202106 ALL NO-AR-CW
        exit 1
else
        YYYYMM=$1
        HH=$2
        ORIGIN=$3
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
DESTDIR=$BASEDIR/$ORIGIN/${YYYY}/${MM}/${DD}/${HH}
DATE1=${YYYY}${MM}01
sel_maxday
DATE2=${YYYY}${MM}${MAXDAY}
HHHH=${HH}00

[ ! -d $DESTDIR ] && mkdir -p $DESTDIR
echo "Destination directory $DESTDIR"

#ORIGINAL SETUP
#for FILE in retrieve1.sh retrieve2.sh retrieve3.sh; do
#  sed "s/{DATE1}/${DATE1}/g;s/{DATE2}/${DATE2}/g;s/{TIME}/${HHHH}/g;s/{HH}/${HH}/g;s/{YYYYMM}/${YYYYMM}/g;s/{DOMAIN}/${ORIGIN}/g" $TEMPLATES/$FILE > $DESTDIR/$FILE
#  cd $DESTDIR
#  sbatch $FILE
#  cd -
#done

if [[ $HH == "ALL" ]]; then
  echo "Submitting all cycles"
  for HH in $(seq -w 0 3 21); do
  for FILE in retrieve1_an_in_par.sh retrieve2_an_in_par.sh retrieve3_an_in_par.sh retrieve_fc_accum_params.sh; do
    sed "s/{DATE1}/${DATE1}/g;s/{DATE2}/${DATE2}/g;s/{TIME}/${HHHH}/g;s/{HH}/${HH}/g;s/{YYYYMM}/${YYYYMM}/g;s/{DOMAIN}/${ORIGIN}/g" $TEMPLATES/$FILE > $DESTDIR/$FILE
    cd $DESTDIR
    sbatch $FILE
    cd -
  done	  
else
  for FILE in retrieve1_an_in_par.sh retrieve2_an_in_par.sh retrieve3_an_in_par.sh retrieve_fc_accum_params.sh; do
    sed "s/{DATE1}/${DATE1}/g;s/{DATE2}/${DATE2}/g;s/{TIME}/${HHHH}/g;s/{HH}/${HH}/g;s/{YYYYMM}/${YYYYMM}/g;s/{DOMAIN}/${ORIGIN}/g" $TEMPLATES/$FILE > $DESTDIR/$FILE
    cd $DESTDIR
    sbatch $FILE
    cd -
  done
fi
