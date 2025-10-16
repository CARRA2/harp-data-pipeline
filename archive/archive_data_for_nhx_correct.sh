#!/usr/bin/env bash

# Copy data from ecfs, update the headers and archive

export MARS_DATABASE="marser"
#export MARS_DATABASE=marsscratch
if [ -z $ECFPROJ_LIB ]; then
source env.sh
source load_eccodes.sh
else
source ${ECFPROJ_LIB}/bin/env.sh #set some environment variables below
source ${ECFPROJ_LIB}/bin/load_eccodes.sh #set some environment variables below
fi


#SBATCH --mem-per-cpu=16GB
#SBATCH --time=2:00:00
#SBATCH --account=$SBU_CARRA_MEANS

#module load ecmwf-toolbox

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
  echo "Changing all headers"
  HEAD_SCR=/perm/nhx/CARRA_means/carra_means/bashscripts/rules_correct_files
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

#--------------------------------------------------------------


archive_monthly_an_others()
{
# archive all monthly means for an files
## monthly first
FTYPE=an
DATE=${PERIOD}01 #this is for monthly
cd $WRK
for LTYPE in hl ml pl sol; do
  FILE=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
  count_fields 
  echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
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

archive_monthly_an_sfc()
{
# archive sfc monthly means for an 
FTYPE=an
DATE=${PERIOD}01 #this is for monthly
cd $WRK
#explicit change here for surface due to changes in parameters:
# Surface roughness (climatological)  173  becomes 235244
#Sea ice surface temperature  260649     becomes 263006
#this should work up to 2023? Note commented line below, that apparently worked for previous years?
# Testing this from 1993
LTYPE=sfc
FILE=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
count_fields 
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 0,
    LEVELIST   = $LEVELS,
    PARAM      = 33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/228141/228164/260057/260107/260108/260242/260260/260289/174096/260001/228032/235244/260651/31/263006/260650,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = $EXPECT 
EOF

## for sfc fields explicit list because of the change from 173 to 235244 when changing headers
#LTYPE=sfc
#FILE=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
#count_fields 
#echo "$FTYPE with $LTYPE for $LEVELS in $FILE"
#mars   << EOF
#archive,source=$FILE,database=$MARS_DATABASE,
#    DATE       = $DATE,
#    TIME       = 0000,
#    ORIGIN     = $ORIGIN,
#    STEP       = 0,
#    LEVELIST   = $LEVELS,
#    PARAM      = 31/33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/174096/174098/228032/228141/228164/235244/260001/260057/260107/260108/260242/260260/260289/260650/260651/263006,
#    EXPVER     = prod,
#    CLASS      = RR,
#    LEVTYPE    = $LTYPE,
#    TYPE       = $FTYPE,
#    STREAM     = MODA,
#    EXPECT     = $EXPECT 
#EOF

cd -
}

archive_daily_an_others()
{
# archive all daily means for an files
# daily means
FTYPE=an
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
cd $WRK
for LTYPE in hl ml pl sol; do
  for DATE in $(seq -w $date_beg $date_end); do
    FILE=daily_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields 
    echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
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
# explicit for sfc because of the change in sfc due to 173 becoming 235244 when changing headers
#PARAM      = 31/33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/174096/174098/228032/228141/228164/235244/260001/260057/260107/260108/260242/260260/260289/260650/260651/263006,
#second change? This worked from 1993
#    PARAM      = 33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/228141/228164/260057/260107/260108/260242/260260/260289/174096/260001/228032/235244/260651/31/263006/260650,
}

archive_daily_an_sfc()
{
# archive all daily means for an files
# daily means
FTYPE=an
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
cd $WRK
LTYPE=sfc
  for DATE in $(seq -w $date_beg $date_end); do
    FILE=daily_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields 
    echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 0,
    PARAM      = 33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/228141/228164/260057/260107/260108/260242/260260/260289/174096/260001/228032/235244/260651/31/263006/260650,
    LEVELIST   = $LEVELS,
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


archive_monthly_accum()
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
mars   << EOF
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
cd -
}

archive_monthly_fc()
{
DATE=${PERIOD}01 #this is for monthly
LTYPE=sfc
FTYPE=fc
cd $WRK
FILE=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
count_fields 
echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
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
cd -
}

archive_monthly_minmax()
{
DATE=${PERIOD}01 #this is for monthly
LTYPE=sfc
FTYPE=fc
cd $WRK
#special case for minmax means
#FILE=monthly_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
FILE=49_monthly_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new_part1.grib2
count_fields 
echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = 49,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = 1
EOF
FILE=others_monthly_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new_part2.grib2
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = 202/201/260646/260647,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = 4
EOF
cd -
}

#MARSBIN   << EOF
#archive,source=$FILE,database=$MARS_DATABASE,
#    DATE       = $DATE,
#    TIME       = 0000,
#    ORIGIN     = $ORIGIN,
#    STEP       = 3,
#    LEVELIST   = $LEVELS,
#    PARAM      = $PARAMS,
#    EXPVER     = prod,
#    CLASS      = RR,
#    LEVTYPE    = $LTYPE,
#    TYPE       = $FTYPE,
#    STREAM     = MODA,
#    EXPECT     = $EXPECT 
#EOF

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
mars   << EOF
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
  done
cd -
}

archive_daily_sums()
{
FTYPE=fc
LTYPE=sfc
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
cd $WRK
  for DATE in $(seq -w $date_beg $date_end); do
    FILE=daily_sum_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields 
    echo "dailysum of $FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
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
  done
cd -
}

#special case for minmax means
    #FILE=daily_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
#MARSBIN   << EOF
#archive,source=$FILE,database=$MARS_DATABASE,
#    DATE       = $DATE,
#    TIME       = 0000,
#    ORIGIN     = $ORIGIN,
#    STEP       = 3,
#    LEVELIST   = $LEVELS,
#    PARAM      = $PARAMS,
#    EXPVER     = prod,
#    CLASS      = RR,
#    LEVTYPE    = $LTYPE,
#    TYPE       = $FTYPE,
#    STREAM     = DAME,
#    EXPECT     = $EXPECT 
#EOF

archive_daily_minmax()
{
FTYPE=fc
LTYPE=sfc
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
cd $WRK
  for DATE in $(seq -w $date_beg $date_end); do
    FILE=49_daily_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new_part1.grib2
    count_fields 
    echo "dailymmax of $FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = 49,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAME,
    EXPECT     = 1
EOF

    FILE=others_daily_minmax_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new_part2.grib2
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 3,
    LEVELIST   = $LEVELS,
    PARAM      = 202/201/260646/260647,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAME,
    EXPECT     = 4
EOF
  done
cd -
}

archive_daily_an_sfc_2023()
{
# archive all daily means for an files
# daily means
FTYPE=an
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY
cd $WRK
LTYPE=sfc
  for DATE in $(seq -w $date_beg $date_end); do
    FILE=daily_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_new.grib2
    count_fields
    echo "$FTYPE with $LTYPE doing $PARAMS  $LEVELS in $FILE"
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 0,
    PARAM      = 31/33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/174096/174098/228032/228141/228164/235244/260001/260057/260107/260108/260242/260260/260289/260650/260651/263006,
    LEVELIST   = $LEVELS,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = DAME,
    EXPECT     = $EXPECT
EOF
  done

cd -
###   PARAM      = 33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/228141/228164/260057/260107/260108/260242/260260/260289/174096/260001/228032/235244/260651/31/263006/260650,
}

archive_monthly_an_sfc_2023()
{
# archive sfc monthly means for an
FTYPE=an
DATE=${PERIOD}01 #this is for monthly
cd $WRK
#explicit change here for surface due to changes in parameters:
# Surface roughness (climatological)  173  becomes 235244
#Sea ice surface temperature  260649     becomes 263006
#this should work up to 2023? Note commented line below, that apparently worked for previous years?
# Testing this from 1993
LTYPE=sfc
FILE=monthly_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${PERIOD}_new.grib2
count_fields
mars   << EOF
archive,source=$FILE,database=$MARS_DATABASE,
    DATE       = $DATE,
    TIME       = 0000,
    ORIGIN     = $ORIGIN,
    STEP       = 0,
    LEVELIST   = $LEVELS,
    PARAM      = 31/33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/174096/174098/228032/228141/228164/235244/260001/260057/260107/260108/260242/260260/260289/260650/260651/263006,
    EXPVER     = prod,
    CLASS      = RR,
    LEVTYPE    = $LTYPE,
    TYPE       = $FTYPE,
    STREAM     = MODA,
    EXPECT     = $EXPECT
EOF
cd -
}


#--------------------------------------------------------------

#this part can be done by nhx

# using this to test errors in missing param in an fields
#source archive_an_fields_special_case.sh # $PERIOD $ORIGIN

#### DAILY
archive_daily_an_sfc # special case for sfc an daily- Replaced by the one below
archive_daily_an_sfc_2023 # special case for sfc an daily
archive_daily_an_others
archive_daily_fc
archive_daily_sums
archive_daily_minmax

#### MONTHLY
#archive_monthly_an_sfc # special case for sfc an monthly. Replaced by the one below
archive_monthly_an_sfc_2023 # special case for sfc an monthly
archive_monthly_an_others
archive_monthly_fc
archive_monthly_accum
archive_monthly_minmax
#cd /home/nhx/scr/carra_means/archive
#source ./check_for_errors.sh
#cd -
