#!/usr/bin/env bash
# NOTE: ONLY copying the data from ecfs here at the moment

# Copy data from ecfs, update the headers and archive
# NOTE: only nhx can use marser, for any other user use marsscratch
export MARS_DATABASE="marsscratch"
#export MARS_DATABASE="marser"
source env.sh
source load_eccodes.sh

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

#module load ecmwf-toolbox
# 202401: using these to test archiving of all parameters in mars
#module unload ecmwf-toolbox
#export PATH=/perm/marm/eccodes_2.33.1/bin:$PATH
#export ECCODES_DIR=/perm/marm/eccodes_2.33.1

#module load ecmwf-toolbox/2024.02.0.0

#changing the MARS command such that it will use the correct temporary binary
MARSBIN() {
#old temporary solution:
#mars -b /usr/local/apps/mars/versions/6.33.17.3_test/bin/mars.bin
mars
}
export -f MARSBIN
ml eclib


if [ -z $1 ]; then
  echo "Copies data from ecfs ONLY"
  echo "Please privide 2 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  exit
else
  PERIOD=$1
  ORIGIN=$2
fi


YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}
WRK=$MEANS_OUTPUT/$ORIGIN/$YYYY/$MM

copy_from_ecfs()
{
ECF_DIR=ec:/nhd/CARRA/climate_means/$ORIGIN/$YYYY/$MM
echo "Copying data from ecfs for $YYYY $MM $ORIGIN"
[ ! -d WRK ] && mkdir -p $WRK
ecp $ECF_DIR/month*grib2 $WRK
ecp $ECF_DIR/dai*grib2 $WRK
}

change_headers() {
  #Change the headers
  echo "Changing all headers"
  HEAD_SCR=/home/nhd/scripts/carra/carra_means/bashscripts/rules_correct_files
  for MD in $(ls -d $HEAD_SCR/mon*); do
     cd $MD
     GET_SCR=$(ls *ksh)
     ./$GET_SCR $PERIOD $ORIGIN
     cd -
  done

  for DD in $(ls -d $HEAD_SCR/dai*); do
     cd $DD
     GET_SCR=$(ls *ksh)
     ./$GET_SCR $PERIOD $ORIGIN
     cd -
  done
}



count_fields()
{
  OUT=$(grib_ls -p param $FILE | sort -u | grep -v messages | grep -v grib2 | grep -v para | sort -n)
  PARAMS=$(echo $OUT | sed "s# #/#g")
  
  OUT=$(grib_ls -p level $FILE  | sort -u | grep -v messages | grep -v grib2 | grep -v lev | sort -n)
  LEVELS=$(echo $OUT | sed "s# #/#g")
  EXPECT=$(grib_count $FILE)
  export PARAMS
  export LEVELS
  export EXPECT
}

#archive_monthly_daily_an()
archive_monthly_an()
{
# archive all monthly means for an files
## monthly first
FTYPE=an
DATE=${PERIOD}01 #this is for monthly
cd $WRK
for LTYPE in hl ml pl sfc sol; do
  FILE=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
  count_fields 
  echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 0,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = $EXPECT 
EOF
done
cd -
}

archive_daily_an()
{
# archive all daily means for an files
# daily means
FTYPE=an
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
echo $date_beg $date_end
cd $WRK
for LTYPE in hl ml pl sfc sol; do
  for DATE in $(seq -w $date_beg $date_end); do
    FILE=daily_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields 
    echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 0,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAME,
    EXPECT     = $EXPECT 
EOF
  done
done
cd -
}


archive_monthly_fc()
{
# monthly mean from fc fields
# monthly mean from daily sums
# monthly minmax 
DATE=${PERIOD}01 #this is for monthly
LTYPE=sfc
FTYPE=fc
cd $WRK
FILE=monthly_mean_accum_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
count_fields 
echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
#note: there is no step field below
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 1200,
    ORIGIN     = $ORIGIN,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = $EXPECT 
EOF

FILE=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
count_fields 
echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 2100,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = $EXPECT 
EOF

FILE=monthly_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
count_fields 
echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = $EXPECT 
EOF

cd -
}

archive_daily_fc()
{
# daily from fc fields
# daily sums for accumulated quantities
# daily minmax 
FTYPE=fc
LTYPE=sfc
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
cd $WRK
  for DATE in $(seq -w $date_beg $date_end); do
    FILE=daily_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields 
    echo "dailymean of $FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 2100,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAME,
    EXPECT     = $EXPECT 
EOF
    FILE=daily_sum_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields 
    echo "dailysum of $FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 1200,
    ORIGIN     = $ORIGIN,
    STEP       = 18,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAME,
    EXPECT     = $EXPECT 
EOF
    FILE=daily_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields 
    echo "dailymmax of $FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
MARSBIN   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAMS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAME,
    EXPECT     = $EXPECT 
EOF
  done
cd -
}

#--------------------------------------------------------------
copy_from_ecfs

#all below moved to 
# change_all_headers.sh
# archive_to_marsscratch.sh


#change_headers
##Monthly
#archive_monthly_an
#archive_monthly_fc
#
##archive_monthly_daily_an #REPLACED
##Daily:
#archive_daily_an
#archive_daily_fc
