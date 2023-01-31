#!/bin/bash
# PRODUCTION for HL levels, AN files
# The output is one file per day with all the daily means for the given level type

source $HOME/bin/utils.sh #a few other functions I need below
gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=an  
step=3 
levtype=hl
levelist="500/400/300/250/200/150/100/75/50/30/15" 
param=(10 54 130 157 246 247 3031)

if [[ -z $1 ]]; then
	echo "Please provide date and origin (running stream) to process"
  echo "Example: 20220630 carra_IGB_TU"
  exit 1
else
  date=$1
  origin=$2
  # Only using origin in local experiments, otherwise taking from env vars in config.aa
  [ -z $origin ] && origin=$suiteName
  [ -z $RESDIR ] && RESDIR=$SCRATCH/production/$origin/$YYYY/$MM  
  if [ -z $HHOME ]; then
       HHOME=$SCRATCH/carra_tu_mock_data/hm_home/$origin #mock data
  else
     HHOME=$HHOME/$origin #adding the stream from the CLI in production	  
  fi
  [[ ! -d $RESDIR ]] && mkdir -p $RESDIR
  echo "Using $HHOME to read the input data"
  echo "Using $RESDIR to write the output data"
fi

YYYY=$(substring $date 1 4) #substring is parf ot the eclib tools
MM=$(substring $date 5 6)

# extract the relevant data for this type, to be able to put it in the same file later
concat_params=() #to cat all params at the end
for p in ${param[@]}; do
  concat_cycles=() #will cat all cycles
  echo "Calculating daily mean for parameter $p of type $levtype on $date"
  for cylong in $(seq -w 0000 300 2100); do
    cyshort=$(substring $cylong 1 2) # 2-digit version of the number above
    in=$HHOME/${date}_${cyshort}/carra_grib2/${type}.${date}.${cylong}.${levtype}.grib2
    out=$RESDIR/${type}_${p}_${date}_${levtype}_${cylong}.grib2
    ffile=$RESDIR/filter_rule_${levtype}
    #Extract $p from $in and write it to $out
    cat  << EOF > $ffile
   if (( date == $date && paramId == $p))
    {
    write "$out";
    }
EOF
   if [ -f $in ]; then
      grib_filter $ffile $in
      concat_cycles+=($out)
      done #cycles
      gfile=$RESDIR/${type}_${p}_${levtype}_${date}_insta.grib
      cat ${concat_cycles[@]} > $gfile
      base=$(basename $gfile)
      mfile=$RESDIR/daily_mean_${base}
      $gmean -k time,step -i $gfile -o $mfile -n 8
      rm -f $gfile
      rm -f ${concat_cycles[@]}
      concat_params+=($mfile) #add this parameter to array to concat at the end
  else
      echo "$in not found! Not processing this file"
      continue      
  fi    
done #for the parameters
#put it all in one file at the end, IF all the files are there!

if [ ${#concat_params[@]} == 8 ]; then
    out=$RESDIR/daily_mean_${type}_${levtype}_${date}_insta.grib
    cat ${concat_params[@]} > $out
    rm -f ${concat_params[@]}
    rm -f $ffile
    chmod 755 $out
else
    echo "Not enough cycles to concat for hl levels"
    echo "Only following levels are available"
    echo "${concat_params[@]}"    
fi
