#!/usr/bin/env bash

# Copy data from ecfs, update the headers and archive

#export MARS_DATABASE=mars
export MARS_DATABASE=marsscratch


source env.sh
module load ecmwf-toolbox
ml eclib

if [ -z $1 ]; then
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
  HEAD_SCR=/home/nhd/scripts/carra/carra_means/bashscripts/rules_correct_files/new_scr_202312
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

copy_from_ecfs
change_headers

exit

count_fields()
{
  OUT=$(grib_ls -p param $MM | sort -u | grep -v messages | grep -v grib2 | grep -v para | sort -n)
  PARAMS=$(echo $OUT | sed "s# #/#g")
  
  OUT=$(grib_ls -p level $MM  | sort -u | grep -v messages | grep -v grib2 | grep -v lev | sort -n)
  LEVELS=$(echo $OUT | sed "s# #/#g")
  DATE=${PERIOD}01 #this is for hl levels
  EXPECT=$(grib_count $MM)
  export PARAMS
  export LEVELS
  export EXPECT
}
#F=$WDIR/monthly_mean_no-ar-ce_an_hl_202301.grib2
#FMARS=$WDIR/$(basename $F .grib2)_mars.grib2
##set the stream
#grib_filter -o $FMARS grb_head_chng_monthly_mean_rules $F

LTYPE=hl
FTYPE=an

# archive all monthly means for an files
cd $WRK
for LTYPE in hl ml pl sfc sol; do
  MM=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
  count_fields 
  echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $MM"
mars   << EOF
archive,source=$F,database=$MARS_DATABASE,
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

LTYPE=sfc
FTYPE=fc
MM=monthly_mean_accum_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
count_fields 
echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $MM"
mars   << EOF
archive,source=$F,database=$MARS_DATABASE,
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
exit
cd -
