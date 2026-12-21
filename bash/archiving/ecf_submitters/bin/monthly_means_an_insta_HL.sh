#!/bin/bash

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

[ "$#" -ge 2 ] || fail "Usage: $0 YYYYMM ORIGIN --params PARAMS --output-dir DIR --means-tools-dir DIR"
period=$1
origin=$2
shift 2
explicit_params=""
explicit_output=""
explicit_tools=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --params|--output-dir|--means-tools-dir)
      option=$1
      [ "$#" -ge 2 ] && [ -n "$2" ] && [[ "$2" != --* ]] || fail "$option requires a value"
      case "$option" in
        --params) explicit_params=$2 ;;
        --output-dir) explicit_output=$2 ;;
        --means-tools-dir) explicit_tools=$2 ;;
      esac
      shift 2
      ;;
    *) fail "Unknown argument: $1" ;;
  esac
done
explicit_params=${explicit_params//,/\/}
[[ "$explicit_params" =~ ^[0-9]+(/[0-9]+)*$ ]] || fail "--params must contain numeric codes separated by commas or slashes"
[[ "$explicit_output" = /* ]] || fail "--output-dir must be an absolute directory"
[[ "$explicit_tools" = /* ]] || fail "--means-tools-dir must be an absolute directory"
readonly explicit_params explicit_output explicit_tools

module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
[ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
[ -x "$explicit_tools/grib_mean.x" ] || fail "Missing executable $explicit_tools/grib_mean.x"
source "$explicit_tools/utils.sh" || fail "Could not load utilities"
MEANS_OUTPUT=$explicit_output
gmean="$explicit_tools/grib_mean.x"
IFS='/' read -ra PARAMS <<< "$explicit_params"
printf 'Effective settings: period=%s origin=%s params=%s output=%s mean_executable=%s\n' \
  "$period" "$origin" "$explicit_params" "$MEANS_OUTPUT" "$gmean"

#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

# monthly means for an type instantaneous, levels: hl, ml and pl

# This script takes all the days and calculates the monthly mean for all levels specified above
# The files are merged into one per day for all parameters
# and one monthly file per period and level type is generated at the end

NF_EXP=715 #expected number of fields in monthly or daily file. Pre calculated for ML ONLY. TODO for the rest?

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM
mkdir -p -- "$WDIR" || fail "Could not create output directory $WDIR"

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01
type=an
#levtype=ml

#############################################
#monthly mean for instantaneous parameters
#############################################
do_monthly_means()
{
LEVTYPE=${levtype^^} #capitalize for path
DATADIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/$LEVTYPE

for param in "${PARAMS[@]}"; do
 input_files=() # to feed the gmean command
 counts_files=() # just to check number of fields in each file
 for date in $(seq -w $date_beg $date_end); do
   IN=$DATADIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}.grib2
   if [ ! -f "$IN" ]; then
     echo "ERROR: data stream incomplete! Date $date is missing: $IN"
     exit 1     
   fi
   input_files+=(-i "$IN")
   counts_files+=($(grib_count "$IN"))
 done
 OUT=$DATADIR/monthly_mean_${origin}_${type}_${param}_${levtype}_$period.grib2
 "$gmean" -k date "${input_files[@]}" -o "$OUT" -n "$MAXDAY" || { rm -f "$OUT"; echo " WARNING: Failed to calculate monthly mean for $OUT"; continue; }
 chmod 755 "$OUT"
 #check number of fields:
 final_count=$(grib_count "$OUT")
 echo "Final count of parameters in $OUT: $final_count"
 echo "Number of parameters in all $levtype files: ${counts_files[@]}"
done
}

merge_files()
{
LEVTYPE=${levtype^^} #capitalize for path
DATADIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/$LEVTYPE
echo $LEVTYPE

# merge monthly means for all parameters in one file
# also merge the daily means in one file afterwards

month_means=() # to concatenate monthly means in one file at the end
missing_month_mean=false
for param in "${PARAMS[@]}"; do
 OUT=$DATADIR/monthly_mean_${origin}_${type}_${param}_${levtype}_$period.grib2
 [ -f "$OUT" ] || missing_month_mean=true
 month_means+=("$OUT")
done
MONTHLY_MEAN=$WDIR/monthly_mean_${origin}_${type}_${levtype}_${period}.grib2
if $missing_month_mean; then
 rm -f "$MONTHLY_MEAN"
 echo " WARNING: Skipping incomplete monthly mean merge for $MONTHLY_MEAN"
else
 echo "Merging the monthly means in one file for $LEVTYPE levels: $MONTHLY_MEAN"
 if cat "${month_means[@]}" > "$MONTHLY_MEAN"; then
  FCOUNT=$(grib_count "$MONTHLY_MEAN")
 else
  rm -f "$MONTHLY_MEAN"
  echo " WARNING: Failed to merge monthly means for $MONTHLY_MEAN"
 fi
fi
#echo "Final count of fields: $FCOUNT (expected: $NF_EXP)"

echo "Now merging the daily means"
# merge daily means for all parameters in one file
 for date in $(seq -w $date_beg $date_end); do
  day_means=() # to concat day means
   for param in "${PARAMS[@]}"; do
   IN=$DATADIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}.grib2
   day_means+=("$IN")
  done
  DAILY_MEAN=$WDIR/daily_mean_${origin}_${type}_${levtype}_${date}.grib2
  echo "Merging the daily means for $date in one file for $LEVTYPE levels: $DAILY_MEAN"
  cat "${day_means[@]}" > "$DAILY_MEAN"
  FCOUNT=$(grib_count "$DAILY_MEAN")
  #echo "Final count of fields: $FCOUNT (expected: $NF_EXP)"
 done 

#remove the temporary directory where I split the parameters for the level type
 #### rm -rf $DATADIR

}


#the daily means of type sfc are treated separately, since they are all in one file per day already
do_monthly_sfc()
{
LEVTYPE=${levtype^^} #capitalize for path
DATADIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/ #$LEVTYPE
echo "Doing monthly means for analysis instantaneous parameters of type $levtype"
 input_files=()
 for date in $(seq -w $date_beg $date_end); do
   IN=$DATADIR/daily_mean_${origin}_${type}_${levtype}_${date}.grib2
   if [ ! -f $IN ]; then
     echo "ERROR: data stream incomplete! Date $date is missing: $IN"
     exit 1
   fi
   input_files+=("-i $IN") # this creates the whole string for all the input files
 done
 OUT=$WDIR/monthly_mean_${origin}_${type}_${levtype}_$period.grib2
 $gmean -k date ${input_files[@]} -o $OUT  -n $MAXDAY || { rm -f "$OUT"; echo " WARNING: Failed to calculate monthly mean for $OUT"; }
 grib_set -s date=$YYYY$MM"01" "$OUT" "$OUT.tmp" && mv "$OUT.tmp" "$OUT"
 # move the daily means to the main directory?
 # mv $DATADIR/daily_mean_${origin}_${type}_${levtype}_* $WDIR
 # rmdir $DATADIR
}



##calculate the monthly means on each separate in the correspoding paths under $MEANS_OUTPUT/$origin/$YYYY/$MM/PL,ML and HL
for levtype in hl; do
echo "Doing monthly means for all parameters of leveltype $levtype"
do_monthly_means
done

#merge all monthly means in one file. Merge all daily means on one file per day
for levtype in hl; do
echo "Doing merging of monthly means for all parameters of leveltype $levtype"
merge_files
done


# for monthly means of sfc type use the function below
#levtype="sfc"
#echo "Doing monthly means for all parameters of leveltype $levtype"
#do_monthly_sfc

# clean the old directories
clean_old_data()
{
for LEVTYPE in HL ML PL; do
DATADIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/$LEVTYPE
rm -rf $DATADIR
done
}

echo "Changing the permissions"
chmod 755 -R "$MEANS_OUTPUT/$origin/$YYYY/$MM"

