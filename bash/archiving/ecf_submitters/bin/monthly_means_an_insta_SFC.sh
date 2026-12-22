#!/bin/bash

#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

# monthly means for an type instantaneous, levels: hl, ml and pl

# This script takes all the days and calculates the monthly mean for all levels specified above
# The files are merged into one per day for all parameters
# and one monthly file per period and level type is generated at the end

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

if [ "$#" -lt 2 ]; then
  fail "Usage: $0 YYYYMM ORIGIN [--output-dir DIR --means-tools-dir DIR --min-days N [--params PARAMS]]"
fi
period=$1
origin=$2
shift 2
explicit_output=""
explicit_tools=""
explicit_min_days=""
explicit_params=""
use_explicit=false
while [ "$#" -gt 0 ]; do
  case "$1" in
    --output-dir|--means-tools-dir|--min-days|--params)
      option=$1
      [ "$#" -ge 2 ] && [ -n "$2" ] && [[ "$2" != --* ]] || fail "$option requires a value"
      case "$option" in
        --output-dir) explicit_output=$2 ;;
        --means-tools-dir) explicit_tools=$2 ;;
        --min-days) explicit_min_days=$2 ;;
        --params) explicit_params=${2//,/\/} ;;
      esac
      use_explicit=true
      shift 2
      ;;
    *) fail "Unknown argument: $1" ;;
  esac
done
if [ "$use_explicit" = true ]; then
  [[ "$explicit_output" = /* ]] || fail "--output-dir must be an absolute directory"
  [[ "$explicit_tools" = /* ]] || fail "--means-tools-dir must be an absolute directory"
  [[ "$explicit_min_days" =~ ^[0-9]+$ ]] && (( 10#$explicit_min_days > 0 )) || fail "--min-days must be a positive integer"
  [ -z "$explicit_params" ] || [[ "$explicit_params" =~ ^[0-9]+(/[0-9]+)*$ ]] || fail "--params must contain numeric codes"
fi
readonly explicit_output explicit_tools explicit_min_days explicit_params use_explicit

if [ "$use_explicit" = true ]; then
  module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
  [ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
  [ -x "$explicit_tools/grib_mean.x" ] || fail "Missing executable $explicit_tools/grib_mean.x"
  source "$explicit_tools/utils.sh" || fail "Could not load utilities"
  MEANS_OUTPUT=$explicit_output
  gmean="$explicit_tools/grib_mean.x"
  MAXDAY_MMEANS=$explicit_min_days
else
  if [ -f ./env.sh ]; then
    source ./env.sh || fail "Could not load ./env.sh"
  else
    source "$ECFPROJ_LIB/share/config/config.aa" || fail "Could not load system configuration"
  fi
  module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
fi

set -x
YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM ; [[ ! -d $WDIR ]] && mkdir -p $WDIR #final results

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01
type=an
#levtype=ml
printf 'Effective settings: period=%s origin=%s min_days=%s output=%s mean_executable=%s explicit=%s\n' \
  "$period" "$origin" "${MAXDAY_MMEANS:-}" "$MEANS_OUTPUT" "$gmean" "$use_explicit"

#############################################
#monthly mean for instantaneous parameters
#############################################
do_monthly_means()
{
LEVTYPE=${levtype^^} #capitalize for path
DATADIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/$LEVTYPE
NDAY=$MAXDAY
for param in ${PARAMS[@]}; do
 input_files=() # to feed the gmean command
 counts_files=() # just to check number of fields in each file
 for date in $(seq -w $date_beg $date_end); do
   IN=$DATADIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}.grib2
   if [ ! -f $IN ]; then
     echo "ERROR(WARNING): data stream incomplete! Date $date is missing: $IN"
     NDAY=$((NDAY-1))
   else
     input_files+=("-i $IN") # this creates the whole string for the gmean command
     counts_files+=($(grib_count $IN))
   fi
 done
 OUT=$DATADIR/monthly_mean_${origin}_${type}_${param}_${levtype}_$period.grib2
 $gmean -k date ${input_files[@]} -o $OUT  -n $NDAY || exit 1
 chmod 755 $OUT
 #check number of fields:
 final_count=$(grib_count $OUT)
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
for param in ${PARAMS[@]}; do
 OUT=$DATADIR/monthly_mean_${origin}_${type}_${param}_${levtype}_$period.grib2
 [ -f "$OUT" ] || missing_month_mean=true
 month_means+=($OUT) # saving to concatenate at the end
done
MONTHLY_MEAN=$WDIR/monthly_mean_${origin}_${type}_${levtype}_${period}.grib2
if $missing_month_mean; then
 rm -f "$MONTHLY_MEAN"
 echo " WARNING: Skipping incomplete monthly mean merge for $MONTHLY_MEAN"
else
 echo "Merging the monthly means in one file for $LEVTYPE levels: $MONTHLY_MEAN"
 if cat ${month_means[@]} > "$MONTHLY_MEAN"; then
  FCOUNT=$(grib_count $MONTHLY_MEAN)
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
   for param in ${PARAMS[@]}; do
   IN=$DATADIR/daily_mean_${origin}_${type}_${levtype}_${date}_${param}.grib2
   day_means+=($IN)
  done
  DAILY_MEAN=$WDIR/daily_mean_${origin}_${type}_${levtype}_${date}.grib2
  echo "Merging the daily means for $date in one file for $LEVTYPE levels: $DAILY_MEAN"
  cat ${day_means[@]} > $DAILY_MEAN
  FCOUNT=$(grib_count $DAILY_MEAN)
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
 if [[ ! ${MAXDAY_MMEANS:-} =~ ^[0-9]+$ ]] || (( 10#$MAXDAY_MMEANS < 1 )); then
   echo "ERROR: MAXDAY_MMEANS must be a positive integer" >&2
   exit 1
 fi
 input_files=()
 for date in $(seq -w $date_beg $date_end); do
   IN=$DATADIR/daily_mean_${origin}_${type}_${levtype}_${date}.grib2
   if [ ! -f "$IN" ]; then
     echo "WARNING: data stream incomplete! Date $date is missing: $IN"
   else
     input_files+=(-i "$IN")
   fi
 done
 NDAY=$((${#input_files[@]} / 2))
 OUT=$WDIR/monthly_mean_${origin}_${type}_${levtype}_$period.grib2
 if (( NDAY >= 10#$MAXDAY_MMEANS )); then
   if [ -n "$explicit_params" ]; then
     IFS='/' read -ra selected_params <<< "$explicit_params"
     for ((i = 1; i < ${#input_files[@]}; i += 2)); do
       IN=${input_files[i]}
       available=$(grib_get -p param "$IN") || { rm -f -- "$OUT"; fail "Could not read parameters from $IN"; }
       for param in "${selected_params[@]}"; do
         if ! grep -Fxq -- "$param" <<< "$available"; then
           rm -f -- "$OUT"
           fail "Requested parameter $param is missing from $IN"
         fi
       done
     done
   fi
   if ! "$gmean" -k date "${input_files[@]}" -o "$OUT" -n "$NDAY"; then
     rm -f -- "$OUT"
     echo "ERROR: Failed to calculate monthly mean for $OUT" >&2
     exit 1
  else
    if ! grib_set -s date=$YYYY$MM"01" "$OUT" "$OUT.tmp" || ! mv "$OUT.tmp" "$OUT"; then
      rm -f -- "$OUT" "$OUT.tmp"
      fail "Failed to set monthly mean date for $OUT"
    fi
    if [ -n "$explicit_params" ]; then
      available=$(grib_get -p param "$OUT") || { rm -f -- "$OUT"; fail "Could not read parameters from $OUT"; }
      for param in "${selected_params[@]}"; do
        if ! grep -Fxq -- "$param" <<< "$available"; then
          rm -f -- "$OUT"
          fail "Requested parameter $param is missing from monthly mean"
        fi
      done
      rules="$OUT.rules.$$"
      selected="$OUT.selected.$$"
      condition=""
      for param in "${selected_params[@]}"; do
        condition="${condition:+$condition || }param == $param"
      done
      printf 'if (%s) { write; }\n' "$condition" > "$rules" || {
        rm -f -- "$rules" "$OUT"
        fail "Could not write GRIB filter"
      }
      if ! grib_filter -o "$selected" "$rules" "$OUT" || [ ! -s "$selected" ]; then
        rm -f -- "$rules" "$selected" "$OUT"
        fail "Could not select monthly parameters"
      fi
      rm -f -- "$rules"
      if ! mv -- "$selected" "$OUT"; then
        rm -f -- "$selected" "$OUT"
        fail "Could not save selected monthly parameters"
      fi
    fi
   fi

 else
   rm -f -- "$OUT"
   echo "ERROR: Failed to calculate monthly means of analysis variables" >&2
   echo "$NDAY days are available out of $MAXDAY, below minimum of $MAXDAY_MMEANS" >&2
   exit 1
 fi
 

 # move the daily means to the main directory?
 # mv $DATADIR/daily_mean_${origin}_${type}_${levtype}_* $WDIR
 # rmdir $DATADIR
}



# for monthly means of sfc type use the function below
levtype="sfc"
echo "Doing monthly means for all parameters of leveltype $levtype"
do_monthly_sfc

# clean the old directories
clean_old_data()
{
for LEVTYPE in HL ML PL; do
DATADIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/$LEVTYPE
rm -rf $DATADIR
done
}
