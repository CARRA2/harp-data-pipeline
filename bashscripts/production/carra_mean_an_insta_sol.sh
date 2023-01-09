#!/bin/bash
# PRODUCTION for SOL levels, AN files
# The output is one file per day with all the daily means for the given level type

#SBATCH --mem-per-cpu=8GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srra


ml ecmwf-toolbox #eccodes and the like
ml eclib # includes scripts like newdata to get correct dates, including leap years
source $HOME/bin/utils.sh #a few other functions I need below

gmean=/home/nhd/scripts/carra/carra_means/src/grib_mean.x

expver=prod
class=rr
stream=oper
type=an  
step=3  
levtype=sol
levelist="2/1" 
p="260199"

if [[ -z $1 ]]; then
        echo "Please provide date and origin (running stream) to process"
  echo "Example: 20220630 carra_IGB_TU"
  exit 1
else
  date=$1
  origin=$2
fi

HHOME=$SCRATCH/hm_home/$origin #change for the production
HHOME=$SCRATCH/carra_tu_mock_data/hm_home/$origin #mock data

YYYY=$(substring $date 1 4) #substring is parf ot the eclib tools
MM=$(substring $date 5 6)
WDIR=$SCRATCH/production/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR

concat_cycles=() #will cat all cycles
echo "Calculating daily mean for parameter $p of type $levtype on $date"
for cylong in $(seq -w 0000 300 2100); do
    cyshort=$(substring $cylong 1 2) # 2-digit version of the number above
    in=$HHOME/${date}_${cyshort}/carra_grib2/${type}.${date}.${cylong}.${levtype}.grib2
    out=$WDIR/${type}_${p}_${date}_${levtype}_${cylong}.grib2
    #Extract $p from $in and write it to $out
    cat  << EOF > filter_rule_${levtype}
   if (( date == $date && paramId == $p))
    {
    write "$out";
    }
EOF
  grib_filter ./filter_rule_${levtype} $in
  concat_cycles+=($out)
done #cycles
echo ${concat_cycles[@]}
gfile=$WDIR/${type}_${p}_${levtype}_${date}_insta.grib
cat ${concat_cycles[@]} > $gfile
base=$(basename $gfile)
mfile=$WDIR/daily_mean_${type}_${levtype}_${date}_insta.grib
$gmean -k time,step -i $gfile -o $mfile -n 8
rm -f $gfile
rm -f ${concat_cycles[@]}
