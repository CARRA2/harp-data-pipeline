#!/usr/bin/env bash

# Archive a single parameter for daily and monthly means
# This script archives one parameter at a time to avoid crashes when individual parameters are missing

export MARS_DATABASE="marser"

if [ -z $ECFPROJ_LIB ]; then
source env.sh
source load_eccodes.sh
else
source ${ECFPROJ_LIB}/bin/env.sh
source ${ECFPROJ_LIB}/bin/load_eccodes.sh
fi

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=2:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml eclib

if [ -z $1 ]; then
  echo "Please provide 3 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  echo "parameter code"
  exit 1
else
  PERIOD=$1
  ORIGIN=$2
  PARAM=$3
fi

echo "Archiving parameter $PARAM for period $PERIOD and origin $ORIGIN"

YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}
WRK=$MEANS_OUTPUT/$ORIGIN/$YYYY/$MM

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

archive_daily_sum_single_param()
{
# Archive daily sums for a single accumulated parameter
FTYPE=fc
LTYPE=sfc
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
cd $WRK

for DATE in $(seq -w $date_beg $date_end); do
  FILE=daily_sum_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_param_${PARAM}_new.grib2
  if [ ! -f "$FILE" ]; then
    echo "WARNING: File $FILE not found, skipping"
    continue
  fi
  count_fields
  echo "Archiving daily sum for param $PARAM on $DATE: $FILE"
  mars << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 1200,
    ORIGIN     = $ORIGIN,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAM,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAAC,
    EXPECT     = $EXPECT 
EOF
done
cd -
}

archive_monthly_mean_single_param()
{
# Archive monthly mean for a single accumulated parameter
DATE=${PERIOD}01
LTYPE=sfc
FTYPE=fc
cd $WRK

FILE=monthly_mean_accum_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_param_${PARAM}_new.grib2
if [ ! -f "$FILE" ]; then
  echo "WARNING: File $FILE not found, skipping monthly mean archive"
  cd -
  return 0
fi

count_fields
echo "Archiving monthly mean for param $PARAM: $FILE"
mars << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 1200,
    ORIGIN     = $ORIGIN,
    LEVELIST   = $LEVELS,
    PARAM      = $PARAM,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = $EXPECT 
EOF
cd -
}

# Execute archiving functions
echo "Starting archive for parameter $PARAM"
archive_daily_sum_single_param
archive_monthly_mean_single_param
echo "Archive completed for parameter $PARAM"
