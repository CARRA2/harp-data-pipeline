#!/usr/bin/env bash
source env.sh #set some env variables below

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

if [ -z $1 ]; then
 echo "This script submits the monthly mean scripts separately or in one go"
 echo "Please provide period in format YYYYMM"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 echo "If no domain is provided both will be done"
 echo "Example: ./submit_monthly_means.sh 202201 no-ar-ce [IAC] [IML] [IMM]"
 echo "IAC IML IMM (set to 1 by default), do only specified means"
 echo ""
 echo "If doall is provided as second argument it will do the whole set of means in one go"
 echo "without splitting it in separate scripts"
 echo "Example: sbatch submit_monthly_means.sh 202202 doall"
 exit 1
else
 PERIOD=$1
 DOM=$2
 IAC=$3
 IML=$4
 IMM=$5
fi
[ -z $3 ] && IAC=1
[ -z $4 ] && IML=1
[ -z $5 ] && IMM=1

submit_all()
{
  if [ -z $DOM ]; then
    for DOM in no-ar-ce no-ar-cw; do
      echo "Doing $DOM"
      [ $IAC == 1 ] && sbatch ./monthly_means_insta_accum.sh $PERIOD $DOM
      [ $IML == 1 ] && sbatch ./monthly_means_insta_ml.sh $PERIOD $DOM
      [ $IMM == 1 ] && sbatch ./monthly_minmax.sh $PERIOD $DOM
  
    done
  else
      echo "Only doing $DOM"
      [ $IAC == 1 ] && sbatch ./monthly_means_insta_accum.sh $PERIOD $DOM
      [ $IML == 1 ] && sbatch ./monthly_means_insta_ml.sh $PERIOD $DOM
      [ $IMM == 1 ] &&  sbatch ./monthly_minmax.sh $PERIOD $DOM
  fi
}

do_all()
{
    for DOMAIN in no-ar-ce no-ar-cw; do
      echo "Doing $DOMAIN"
      source ./monthly_means_insta_accum.sh $PERIOD $DOMAIN
      source ./monthly_means_insta_ml.sh $PERIOD $DOMAIN
      source ./monthly_minmax.sh $PERIOD $DOMAIN
  
    done
}

if [ $DOM == "doall" ]; then
  echo "Doing all domains and levels in one script!"
  do_all
else
  echo "Submitting all scripts separately"
  submit_all
fi

