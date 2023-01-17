#!/bin/bash
# PRODUCTION for SFC levels, SUM of ACCUMULATED variables in FC files
# The output is one file per day with all the daily means for the given level type

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra


ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
ml cdo #for subtracting files below
source $HOME/bin/utils.sh #a few other functions I need below

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=fc
step=3  
levtype=sfc
#This list I got from the google doc in https://docs.google.com/document/d/1rULkNAdFGBgzksslRGZNvhwB03xR8vkWrEozhMS6dgM/edit#
param=(228228 235015 260645 174008 260430 260259 235072 146 147 235019 235071 47 260264 176 169 210 177 175 211 178 179 235017 235018)

if [[ -z $1 ]]; then
        echo "Please provide date and origin (running stream) to process"
  echo "Example: 20220630 carra_IGB_TU"
  exit 1
else
  date=$1
  ydate=$(newdate -D ${date} -1)
  origin=$2
  YYYY=$(substring $date 1 4) #substring is parf ot the eclib tools
  MM=$(substring $date 5 6)
  # Only using origin in local experiments, otherwise taking from env vars in Carra_grib_daily_means
  [ -z $origin ] && origin=$suiteName
  [ -z $RESDIR ] && RESDIR=$SCRATCH/production/$origin/$YYYY/$MM
  [ -z $HHOME ] && HHOME=$SCRATCH/carra_tu_mock_data/hm_home/$origin #mock data
  [ ! -d $RESDIR ] && mkdir -p $RESDIR
  #HHOME=$SCRATCH/hm_home/$origin #change for the production
  #HHOME=$SCRATCH/carra_tu_mock_data/hm_home/$origin #mock data
  echo "Using $HHOME to read the input data"
  echo "Using $RESDIR to write the output data"
fi


concat_params=()
for p in ${param[@]} 
do
    echo "Doing $p"
    cylong=1200
    cyshort=12
    in_yday_12=$HHOME/${ydate}_${cyshort}/carra_grib2/${type}.${ydate}.${cylong}.${levtype}.grib2
    in_tday_12=$HHOME/${date}_${cyshort}/carra_grib2/${type}.${date}.${cylong}.${levtype}.grib2
    out_yday_12=$RESDIR/${type}_${p}_accum_${ydate}_${levtype}_${cylong}.grib2
    out_tday_12=$RESDIR/${type}_${p}_accum_${date}_${levtype}_${cylong}.grib2

    cylong=0000
    cyshort=00
    in_tday_00=$HHOME/${date}_${cyshort}/carra_grib2/${type}.${date}.${cylong}.${levtype}.grib2
    out_tday_00=$RESDIR/${type}_${p}_accum_${date}_${levtype}_${cylong}.grib2

    ffile=$RESDIR/filter_rule_${levtype}
    if [ -f $in_yday_12 ]; then #only to this is if yesterday is available
      echo "$in_yday_12 available"	    
      else
      echo "WARNING: $in_yday_12 not available!"
      echo "Exiting script..."
      exit 1
      [ ! -f $in_tday_00 ] && echo "Input data for $date hour 00 not available. Not doing the daily accumulation for $p"
      [ ! -f $in_tday_12 ] && echo "Input data for $date hour 12 not available. Not doing the daily accumulation for $p"

    fi

      #extract for yesterday at 1200
      cat << EOF > $ffile
   if (( paramId == $p && levelType == 1 && level == 0 && date == $ydate ))
    {
    write "$out_yday_12";
    }
EOF
      echo "Extracting $out_yday_12"
      grib_filter $ffile $in_yday_12
      #extract for today at 0000
      cat << EOF > $ffile
   if (( paramId == $p && levelType == 1 && level == 0 && date == $date ))
    {
    write "$out_tday_00";
    }
EOF
      echo "Extracting $out_tday_00"
      grib_filter $ffile $in_tday_00

      #extract for today at 1200
      cat << EOF > $ffile
   if (( paramId == $p && levelType == 1 && level == 0 && date == $date ))
    {
    write "$out_tday_12";
    }
EOF
      echo "Extracting $out_tday_12"
      grib_filter $ffile $in_tday_12
    #now do the subtractions. Following commented algorithm I used for mars for the backlog (see below)
    #Following internal discussion, for param M
    #acc24(N) = acc0to6 + acc6to18 + acc18to24   where
    #acc0to6 = M(N-1;Z=12;t=18) - M(N-1;Z=12;t=12)
    #acc6to18 = M(N,Z=0,t=18) - M(N,Z=0,t=06)
    #acc18to24 = M(N,Z=12,t=12) - M(N,Z=12,t=06)
    #acc0to6=$RESDIR/tmp_accum_0to6_$p.grib2
    #acc6to18=$RESDIR/tmp_accum_6to18_$p.grib2
    #acc18to24=$RESDIR/tmp_accum_18to24_$p.grib2

    #this one is to check the time steps, which are different from the way they are displayed by grib_ls
    #cdo info $out_tday_00 
    # Example below
    # 12Z file yday 20220713
    # cdo_step cdo_time grib_step 
    # 1 : 2022-07-13 13:00:00 1
    # 2 : 2022-07-13 14:00:00 2
    # 3 : 2022-07-13 15:00:00 3
    # 4 : 2022-07-13 16:00:00 4
    # 5 : 2022-07-13 17:00:00 5
    # 6 : 2022-07-13 18:00:00 6
    # 7 : 2022-07-13 21:00:00 9
    # 8 : 2022-07-14 00:00:00 12
    # 9 : 2022-07-14 03:00:00 15
    # 10 : 2022-07-14 06:00:00 18
    # 11 : 2022-07-14 09:00:00 21
    # 12 : 2022-07-14 12:00:00 24
    # 13 : 2022-07-14 15:00:00 27
    # 14 : 2022-07-14 18:00:00 30

    # 00Z file today 20220714
    # cdo_step cdo_time grib_step 
    # 1   2022-07-14 01:00:00   1
    # 2   2022-07-14 02:00:00   2
    # 3   2022-07-14 03:00:00   3
    # 4   2022-07-14 04:00:00   4
    # 5   2022-07-14 05:00:00   5
    # 6   2022-07-14 06:00:00   6
    # 7   2022-07-14 09:00:00   9
    # 8   2022-07-14 12:00:00   12
    # 9   2022-07-14 15:00:00   15
    # 10   2022-07-14 18:00:00  18
    # 11   2022-07-14 21:00:00  21
    # 12   2022-07-15 00:00:00  24
    # 13   2022-07-15 03:00:00  27
    # 14   2022-07-15 06:00:00  30

    # 12Z file today 20220714
    #cdo info $out_tday_12
    # cdo_step cdo_time grib_step
    # 1   2022-07-14 13:00:00  1
    # 2   2022-07-14 14:00:00  2
    # 3   2022-07-14 15:00:00  3
    # 4   2022-07-14 16:00:00  4
    # 5   2022-07-14 17:00:00  5
    # 6   2022-07-14 18:00:00  6
    # 7   2022-07-14 21:00:00  9
    # 8   2022-07-15 00:00:00  12
    # 9   2022-07-15 03:00:00  15
    # 10   2022-07-15 06:00:00 18
    # 11   2022-07-15 09:00:00 21
    # 12   2022-07-15 12:00:00 24
    # 13   2022-07-15 15:00:00 27
    # 14   2022-07-15 18:00:00 30

    #acc0to6 = M(N-1;Z=12;t=18) - M(N-1;Z=12;t=12)
    cdo sub -seltimestep,10 $out_yday_12 -seltimestep,8 $out_yday_12 $acc0t6
    #acc6to18 = M(N,Z=0,t=18) - M(N,Z=0,t=06)
    cdo sub -seltimestep,10 $out_tday_00 -seltimestep,6 $out_tday_00 $acc6to18
    #acc18to24 = M(N,Z=12,t=12) - M(N,Z=12,t=06)
    cdo sub -seltimestep,8 $out_tday_12 -seltimestep,6 $out_tday_12 $acc18to24

    #Calculate the accumulation by just adding the files in the end
    acc_day=$RESDIR/${type}_${p}_${levtype}_${date}_sum.grib
    cdo enssum $acc0to6 $acc6to18 $acc18to24 $acc_day
    rm $acc0to6 $acc6to18 $acc18to24
    concat_params+=($acc_day)
done
out=$RESDIR/sum_${type}_${levtype}_${date}.grib
cat ${concat_params[@]} > $out
rm -f ${concat_params[@]}
rm -f $ffile
chmod 755 $out
