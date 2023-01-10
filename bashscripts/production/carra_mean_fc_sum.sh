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
  # Only using origin in local experiments, otherwise taking from env vars in Carra_grib_daily_means
  [ -z $origin ] && origin=$suiteName
  [ -z $RESDIR ] && RESDIR=$SCRATCH/production/$origin/$YYYY/$MM
  [ -z $HHOME ] && HHOME=$SCRATCH/carra_tu_mock_data/hm_home/$origin #mock data
  [[ ! -d $RESDIR ]] && mkdir -p $RESDIR
  #HHOME=$SCRATCH/hm_home/$origin #change for the production
  #HHOME=$SCRATCH/carra_tu_mock_data/hm_home/$origin #mock data
  echo "Using $HHOME to read the input data"
  echo "Using $RESDIR to write the output data"
fi

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)

for p in ${param[@]}; do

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

    if [[ -f $in_tday ]] && [[ -f $in_yday ]]; then
      ffile=$RESDIR/filter_rule_${levtype}

      #extract for yesterday at 1200
      cat <<EOF > $ffile
   if (( paramId == $p && levelType == 1 && level == 0 && date == $ydate ))
    {
    write "$out_yday_12";
    }
EOF
      grib_filter $ffile $in_yday

      #extract for today at 0000
      cat <<EOF > $ffile
   if (( paramId == $p && levelType == 1 && level == 0 && date == $date ))
    {
    write "$out_tday_00";
    }
EOF
      grib_filter $ffile $in_tday_00

      #extract for today at 1200
      cat <<EOF > $ffile
   if (( paramId == $p && levelType == 1 && level == 0 && date == $date ))
    {
    write "$out_tday_12";
    }
EOF
      grib_filter $ffile $in_tday_12
    exit 0 # for testing
    #now do the subtractions
    #cdo sub -seltimestep,10

     #Following internal discussion, for param M
     #acc24(N) = acc0to6 + acc6to18 + acc18to24   where
     #acc0to6 = M(N-1;Z=12;t=18) - M(N-1;Z=12;t=12)
     #acc6to18 = M(N,Z=0,t=18) - M(N,Z=0,t=06)
     #acc18to24 = M(N,Z=12,t=12) - M(N,Z=12,t=06)
     #mars << eof
     #retrieve, $com, date=$ydat,time=12,step=18,fieldset=ym06
     #retrieve, $com, date=$ydat,time=12,step=12,fieldset=yp00
     #retrieve, $com, date=$date,time=00,step=18,fieldset=ym18
     #retrieve, $com, date=$date,time=00,step=06,fieldset=yp06
     #retrieve, $com, date=$date,time=12,step=12,fieldset=ym24
     #retrieve, $com, date=$date,time=12,step=06,fieldset=yp18
     #compute, formula="(ym06 - yp00) + (ym18 - yp06) + (ym24 - yp18)",
     #target="$gfile"
eof
    else
     [ ! -f $in_yday ] && echo "Input data for $ydate not available. Not doing the daily accumulation for $p"
     [ ! -f $in_tday ] && echo "Input data for $date not available. Not doing the daily accumulation for $p"
    fi #if both dates available
done
