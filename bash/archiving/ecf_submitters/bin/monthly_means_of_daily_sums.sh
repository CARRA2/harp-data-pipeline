#!/bin/bash

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

if [ "$#" -lt 2 ]; then
  fail "Usage: $0 YYYYMM ORIGIN [PARAM] --params PARAMS --output-dir DIR --means-tools-dir DIR"
fi
period=$1
origin=$2
shift 2
selected_param=""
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
    --*) fail "Unknown option: $1" ;;
    *)
      [ -z "$selected_param" ] || fail "Expected at most one parameter"
      selected_param=$1
      shift
      ;;
  esac
done
explicit_params=${explicit_params//,/\/}
[[ "$explicit_params" =~ ^[0-9]+(/[0-9]+)*$ ]] || fail "--params must contain numeric codes separated by commas or slashes"
[[ "$explicit_output" = /* ]] || fail "--output-dir must be an absolute directory"
[[ "$explicit_tools" = /* ]] || fail "--means-tools-dir must be an absolute directory"
if [ -n "$selected_param" ]; then
  [[ "$selected_param" =~ ^[0-9]+$ ]] || fail "PARAM must be a numeric code"
  [[ "/$explicit_params/" == *"/$selected_param/"* ]] || fail "PARAM must be included in --params"
fi
readonly explicit_params explicit_output explicit_tools selected_param

module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
[ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
[ -x "$explicit_tools/grib_mean.x" ] || fail "Missing executable $explicit_tools/grib_mean.x"
source "$explicit_tools/utils.sh" || fail "Could not load utilities"
MEANS_OUTPUT=$explicit_output
gmean="$explicit_tools/grib_mean.x"

#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

# monthly means for fc type accumulated

printf 'Effective settings: period=%s origin=%s params=%s output=%s mean_executable=%s\n' \
  "$period" "$origin" "$explicit_params" "$MEANS_OUTPUT" "$gmean"

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/SUMS
mkdir -p -- "$WDIR" || fail "Could not create output directory $WDIR"

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01
# for fc files, accumulated at the surface
type=fc
levtype=sfc

merge_month_files()
{
echo "Merging the monthly means of daily sums"
# merge monthly means for all parameters in one file
# also merge the daily means in one file afterwards
month_means=() # to concatenate monthly means in one file at the end
for param in "${PARAMS[@]}"; do
 OUT=$WDIR/monthly_mean_accum_${origin}_${type}_${levtype}_${period}_${param}.grib2
 month_means+=($OUT) # saving to concatenate at the end
done

MONTHLY_MEAN=$MEANS_OUTPUT/$origin/$YYYY/$MM/monthly_mean_accum_${origin}_${type}_${levtype}_${period}.grib2
echo "Merging all monthly means of daily sums in $MONTHLY_MEAN"
cat ${month_means[@]} > $MONTHLY_MEAN
}

merge_day_files()
{
echo "Merging the daily sums"
# merge daily means for all parameters in one file
 for date in $(seq -w $date_beg $date_end); do
  day_means=() # to concat day means
   for param in ${PARAMS[@]}; do
   IN=$WDIR/daily_sum_${origin}_${type}_${levtype}_${date}_${param}.grib2
   day_means+=($IN)
  done
  DAILY_MEAN=$MEANS_OUTPUT/$origin/$YYYY/$MM/daily_sum_${origin}_${type}_${levtype}_${date}.grib2
  echo "Merging all daily means for $date in $DAILY_MEAN"
  cat ${day_means[@]} > $DAILY_MEAN
 done

}

do_monthly_fc_accum()
{
for param in "${PARAMS[@]}"; do
echo "Doing monthly means for accumulated $type $param"
 input_files=()
 for date in $(seq -w $date_beg $date_end); do
   IN=$WDIR/daily_sum_${origin}_${type}_${levtype}_${date}_${param}.grib2
   if [ ! -f "$IN" ]; then
     echo "ERROR: data stream incomplete! Date $date is missing: $IN"
     exit 1
   fi
   input_files+=(-i "$IN")
 done #date
 OUT=$WDIR/monthly_mean_accum_${origin}_${type}_${levtype}_${period}_${param}.grib2
 "$gmean" -k date "${input_files[@]}" -o "$OUT" -n "$MAXDAY" || { rm -f "$OUT"; echo " WARNING: Failed to calculate monthly mean for $OUT"; }
 grib_set -s date=$YYYY$MM"01" "$OUT" "$OUT.tmp" && mv "$OUT.tmp" "$OUT"
done #param
}

if [ -z "$selected_param" ]; then
echo "Doing all parameters in $explicit_params"
IFS='/' read -ra PARAMS <<< "$explicit_params"
else
PARAMS=("$selected_param")
echo "Doing only $selected_param"
fi


#calculate the monthly means on each separate in the correspoding paths under $MEANS_OUTPUT/$origin/$YYYY/$MM/SUMS
echo "Doing monthly means of daily sums for all parameters in accumulated sums"
do_monthly_fc_accum

#Not doing this anymore, since the archival is done directly on the unmerged files
#echo "Doing the merge"
#merge_month_files

#merge_day_files
#remove the temporary directory where I split the parameters for the level type
#NEED TO KEEP THIS! Remove it after archiving
#rm -rf $WDIR

