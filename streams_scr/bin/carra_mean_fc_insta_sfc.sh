#!/bin/bash
# PRODUCTION for SFC levels, FC files
# The output is one file per day with all the daily means for the given level type

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra



ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
source $HOME/bin/utils.sh #a few other functions I need below

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=fc
step=3  
levtype=sfc
levelist=off
#these are the only insta params apperaring exclusively in fc files. Removed the static ones
param=(202 175 177 169 176 201)

if [[ -z $1 ]]; then
  echo "Please provide date and origin (running stream) to process"
  echo "Example: 20220630 carra_IGB_TU"
  exit 1
else
  date=$1
  ydate=$(newdate -D ${date} -1)
  YYYY=$(substring $date 1 4) #substring is parf ot the eclib tools
  MM=$(substring $date 5 6)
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

#note: for fc fields I retrieve from the day before for the first hours of the forecast, hence start staging from day before

# extract the relevant data for this type, to be able to put it in the same file later
concat_params=() #to cat all params at the end
ffile=$RESDIR/filter_rule_${levtype}
for p in ${param[@]}; do
  concat_cycles=() #will cat all cycles	
  echo "Calculating daily mean for parameter $p of type $levtype on $date"
  for cylong in $(seq -w 0000 300 1800); do # I get only these cycles from the current file
    cyshort=$(substring $cylong 1 2) # 2-digit version of the number above
    in=$HHOME/${date}_${cyshort}/carra_grib2/${type}.${date}.${cylong}.${levtype}.grib2
    out=$RESDIR/${type}_${p}_${date}_${levtype}_${cylong}.grib2
    #Extract $p from $in and write it to $out, take step 3 only
    cat  << EOF > $ffile
   if (( date == $date && paramId == $p && time == $cylong && step == 3 ))
    {
    write "$out";
    }
EOF
  grib_filter $ffile $in
  concat_cycles+=($out)
  done #cycles

  #Do it also for the time 21000 on the day before, to get the first steps
  cylong=2100
  cyshort=21
  in=$HHOME/${ydate}_${cyshort}/carra_grib2/${type}.${ydate}.${cylong}.${levtype}.grib2
  out=$RESDIR/${type}_${p}_${ydate}_${levtype}_${cylong}.grib2
  echo "Extracting $out"
    cat  << EOF > $ffile
   if (( date == $ydate && paramId == $p && time == 2100 && step == 3 ))
    {
    write "$out";
    }
EOF
  grib_filter $ffile $in
  gfile=$RESDIR/${type}_${p}_${levtype}_${date}_insta.grib
  cat ${concat_cycles[@]} $out > $gfile
  base=$(basename $gfile)
  mfile=$RESDIR/daily_mean_${base}
  $gmean -k date,time -i $gfile -o $mfile -s date=$date,time=00,step=24 -n 8
  rm -f $gfile
  rm -f ${concat_cycles[@]} $out
  concat_params+=($mfile) #add this parameter to array to concat at the end
done #params

#put it all in one file at the end
out=$RESDIR/daily_mean_${type}_${levtype}_${date}_insta.grib
cat ${concat_params[@]} > $out
rm -f ${concat_params[@]}
rm -f $ffile
chmod 755 $out


