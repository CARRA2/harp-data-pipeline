#!/usr/bin/env bash
# create templates from mars monthly templates
# Uses the templates under mars_month_templates

BASEDIR=/ec/res4/scratch/nhd/mars-pull/backlog
TEMPLATES=mars_month_templates

if [[ -z $y ]] && [[ -z $2 ]] && [[ -z $3 ]]; then
        echo "Please provide year-month, forecast cycle and domain"
        echo "Example 202106 00 no-ar-cw"
        echo "Note: path to store data hardcoded as $BASEDIR (further expanded with origin/yyyy/mm/dd/hh"
	echo "To do all cycles use ALL instead of 2 digits: 202106 ALL no-ar-cw"
        exit 1
else
        YYYYMM=$1
        HH=$2
        ORIGIN=$3
fi

# function to select final day of the month
sel_maxday()
{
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
    DESTDIR=$BASEDIR/$ORIGIN/${YYYY}/${MM}/${DD}/${HH}
    [ ! -d $DESTDIR ] && mkdir -p $DESTDIR
    echo "Destination directory $DESTDIR"
    HHHH=${HH}00
    for FILE in retrieve1_an_in_par.sh retrieve2_an_in_par.sh retrieve3_an_in_par.sh retrieve_fc_accum_params.sh; do
      BN=$(basename $FILE .sh)	    
      SLURM_FILE=$DESTDIR/${BN}_${HH}.sh
      sed "s/{DATE1}/${DATE1}/g;s/{DATE2}/${DATE2}/g;s/{TIME}/${HHHH}/g;s/{HH}/${HH}/g;s/{YYYYMM}/${YYYYMM}/g;s/{DOMAIN}/${ORIGIN}/g" $TEMPLATES/$FILE > $SLURM_FILE
      cd $DESTDIR
      sbatch $SLURM_FILE
      cd -
    done
  done  
else
  [ ! -d $DESTDIR ] && mkdir -p $DESTDIR
  echo "Destination directory $DESTDIR"
  HHHH=${HH}00
  for FILE in retrieve1_an_in_par.sh retrieve2_an_in_par.sh retrieve3_an_in_par.sh retrieve_fc_accum_params.sh; do
    SLURM_FILE=$DESTDIR/$FILE
    sed "s/{DATE1}/${DATE1}/g;s/{DATE2}/${DATE2}/g;s/{TIME}/${HHHH}/g;s/{HH}/${HH}/g;s/{YYYYMM}/${YYYYMM}/g;s/{DOMAIN}/${ORIGIN}/g" $TEMPLATES/$FILE > $SLURM_FILE
    cd $DESTDIR
    sbatch $SLURM_FILE
    cd -
  done
fi
