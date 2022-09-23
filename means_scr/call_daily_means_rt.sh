#!/usr/bin/env bash
#SBATCH --error=log-means-%j.err
#SBATCH --output=log-means-%j.out
#SBATCH --job-name=calc_mean

#grib_mean binary
BIN=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

module load conda
conda activate py38

count_lines()
{
  COUNT=`ls -al $OUTPATH/*.${LTYPE}.* | wc -l`
  if [ $COUNT == $NN ]; then
     echo "All daily means for model level $LYTPE completed "
  else
     echo ">>>> WARNING: number of parameters for $LTYPE is not $NN, but $COUNT"
  fi
}
#See all mars keys
#FILE=/ec/res4/scratch/nhd/carra_tu_mock_data/hm_home/carra_IGB_TU/20220630_00/carra_grib2/an.20220630.0000.pl.grib2
#grib_ls -m $FILE
#TEST=$SCRATCH/test_means.grb2
#$BIN -i $FILE  -o $TEST -k step -s param=60

DATA_PATH=/ec/res4/scratch/nhd/carra_tu_mock_data/hm_home
STREAM=carra_NE_TU
DTG=2022063000
DATE=`echo $DTG | awk '{print substr($1,1,8)}'`
HH=`echo $DTG | awk '{print substr($1,9,10)}'`
DTG_STR=${DATE}_${HH}
OUTPATH=$DATA_PATH/$STREAM/$DTG_STR/carra_daily_means

# pressure levels
# all available in both an and fc files. All non accumulated. This must give 14 parameters total
# Expected number of fields: 14
#NN=14
#LTYPE="pl" 
#python calc_means_prod.py -day -hm_home $DATA_PATH -stream $STREAM -dtg $DTG -ltype $LTYPE
#count_lines


# height levels
# all available in both an and fc files. All non accumulated. This must give 14 parameters total
# Expected number of fields: 7

NN=7
LTYPE="hl" 
python calc_means_prod.py -day -hm_home $DATA_PATH -stream $STREAM -dtg $DTG -ltype $LTYPE
count_lines
