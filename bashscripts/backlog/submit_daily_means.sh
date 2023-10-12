#!/usr/bin/env bash

source env.sh #set some env variables below

if [ -z $1 ]; then
 echo "This script submits the carra_mean scripts"
 echo "Minimum argument is the period in format YYYYMM"
 echo "Alternatively include the domain (ie, no-ar-ce or no-ar-cw)"
 echo "Example: ./submit_daily_means.sh 202301 no-ar-cw [1:IHL 1:IPL 1:ISL 1:ISF 1:IML 1:IAC]"
 echo "If domain not provided, it will submit the scripts for both!"
 echo "If doall is provided as second argument it will do the whole set of means in one go"
 echo "without splitting it in separate scripts"
 echo "Example: sbatch submit_daily_means.sh 202202 doall"
 exit 1
else
 PERIOD=$1
 DOM=$2
#these are just additional keys to control submission below
 IHL=$3 #for hl levels
 IPL=$4 #for pl levels
 ISL=$5 #for soil levels
 ISF=$6 #for sfc levels
 IML=$7 #for ml levels
 IAC=$8 #for accum params
 IMM=$9 #for minmax parameters
 IFC=$10 #for inst params from FC files
fi
[ -z $3 ] && IHL=1
[ -z $4 ] && IPL=1
[ -z $5 ] && ISL=1
[ -z $6 ] && ISF=1
[ -z $7 ] && IML=1
[ -z $8 ] && IAC=1
[ -z $9 ] && IMM=1
[ -z $10 ] && IFC=1


export JOB_NAME_DMEANS=$PERIOD
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS
#SBATCH --job-name=$JOB_NAME_DMEANS

#do all in this script
do_all()
{
  for DOMAIN in no-ar-ce no-ar-cw; do
    echo "Doing $DOMAIN"
    # AN files, instantaneous parameters for hl,pl,sol and sfc
    source daily_mean_an_insta_hl.sh $PERIOD $DOMAIN
    source daily_mean_an_insta_pl.sh $PERIOD $DOMAIN
    source daily_mean_an_insta_sol.sh $PERIOD $DOMAIN
    source daily_mean_an_insta_sfc.sh $PERIOD $DOMAIN
    ### ML OFF for now, since it takes very long source daily_mean_an_insta_ml.sh $PERIOD $DOMAIN
    #MISSING: minmax and fc insta
    # FC files, instantaneous parameters
    source daily_mean_fc_insta_sfc.sh $PERIOD $DOMAIN
    # FC files, accumulations
    source daily_sum_fc_accum_sfc.sh $PERIOD $DOMAIN
  done
}

# submit independent scripts for each level type
submit_all()
{
if [ -z $DOM ]; then
  for DOM in no-ar-ce no-ar-cw; do
    echo "Doing $DOM"
    # AN files, instantaneous parameters for hl,pl,sol and sfc
    [ $IHL == 1 ] &&  sbatch daily_mean_an_insta_hl.sh $PERIOD $DOM --job-name=d_hl_${DOM:6:8}_${PERIOD:2:6}
    [ $IPL == 1 ] && sbatch daily_mean_an_insta_pl.sh $PERIOD $DOM --job-name=d_pl_${DOM:6:8}_${PERIOD:2:6}
    [ $ISL == 1 ] && sbatch daily_mean_an_insta_sol.sh $PERIOD $DOM --job-name=d_so_${DOM:6:8}_${PERIOD:2:6}
    [ $ISF == 1 ] && sbatch daily_mean_an_insta_sfc.sh $PERIOD $DOM --job-name=d_sf_${DOM:6:8}_${PERIOD:2:6}
    [ $IML == 1 ] && sbatch daily_mean_an_insta_ml.sh $PERIOD $DOM --job-name=d_ml_${DOM:6:8}_${PERIOD:2:6}
    # FC files, instantaneous parameters of minmax type
    [ $IMM == 1 ] && sbatch daily_minmax_fc_insta_sfc.sh $PERIOD $DOM --job-name=d_minmax_${DOM:6:8}_${PERIOD:2:6}
    # FC files, instantaneous parameters from fc files
    [ $IFC == 1 ] && sbatch daily_mean_fc_insta.sh $PERIOD $DOM --job-name=d_fc_ins_${DOM:6:8}_${PERIOD:2:6}
    # FC files, accumulations
    [ $IAC == 1 ] && sbatch daily_sum_fc_accum_sfc.sh $PERIOD $DOM --job-name=d_acc_${DOM:6:8}_${PERIOD:2:6}
  done
else
    echo "Only doing $DOM"
    # AN files, instantaneous parameters for hl,pl,sol and sfc
    [ $IHL == 1 ] && sbatch daily_mean_an_insta_hl.sh $PERIOD $DOM --job-name=d_hl_${DOM:6:8}_${PERIOD:2:6}
    [ $IPL == 1 ] && sbatch daily_mean_an_insta_pl.sh $PERIOD $DOM --job-name=d_pl_${DOM:6:8}_${PERIOD:2:6}
    [ $ISL == 1 ] && sbatch daily_mean_an_insta_sol.sh $PERIOD $DOM --job-name=d_so_${DOM:6:8}_${PERIOD:2:6}
    [ $ISF == 1 ] && sbatch daily_mean_an_insta_sfc.sh $PERIOD $DOM --job-name=d_sf_${DOM:6:8}_${PERIOD:2:6}
    [ $IML == 1 ] && sbatch daily_mean_an_insta_ml.sh $PERIOD $DOM --job-name=d_ml_${DOM:6:8}_${PERIOD:2:6}
    # FC files, instantaneous parameters of minmax type
    [ $IMM == 1 ] && sbatch daily_minmax_fc_insta_sfc.sh $PERIOD $DOM --job-name=d_minmax_${DOM:6:8}_${PERIOD:2:6}
    # FC files, instantaneous parameters from fc files
    [ $IFC == 1 ] && sbatch daily_mean_fc_insta.sh $PERIOD $DOM --job-name=d_fc_ins_${DOM:6:8}_${PERIOD:2:6}
    # FC files, accumulations
    [ $IAC == 1 ] && sbatch daily_sum_fc_accum_sfc.sh $PERIOD $DOM --job-name=d_acc_${DOM:6:8}_${PERIOD:2:6}
fi
}


if [[ $DOM == "doall" ]] && [[ -n $DOM ]] ; then
  echo "Doing all domains and levels in one script!"
  do_all
else
  echo "Submitting all daily means scripts separately"
  submit_all
fi
