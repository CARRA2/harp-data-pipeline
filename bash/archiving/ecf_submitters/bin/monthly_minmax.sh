#!/usr/bin/env bash
fail() {
  echo "ERROR: $*" >&2
  exit 1
}

if [ "$#" -lt 2 ]; then
  fail "Usage: $0 YYYYMM ORIGIN --params PARAMS --output-dir DIR --means-tools-dir DIR"
fi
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
IFS='/' read -ra all_permitted <<< "$explicit_params"
for param in "${all_permitted[@]}"; do
  case "$param" in
    201|202) ;;
    *) fail "Unsupported monthly min/max parameter: $param" ;;
  esac
done
readonly explicit_params explicit_output explicit_tools

module load ecmwf-toolbox eclib python3 || fail "Could not load runtime modules"
#conda activate glat || fail "Could not activate glat environment"
[ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
source "$explicit_tools/utils.sh" || fail "Could not load utilities"
MEANS_OUTPUT=$explicit_output
minmax_script="$(dirname "${BASH_SOURCE[0]}")/calc_monthly_minmax.py"
IFS='/' read -ra all_permitted <<< "$explicit_params"
printf 'Effective settings: period=%s origin=%s params=%s output=%s\n' \
  "$period" "$origin" "$explicit_params" "$MEANS_OUTPUT"

#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

# BACKLOG for the monthly means
# This script calculates the min or max monthly value over
# a number of min/max parameters found in the files:
# daily_minmax_ORIGIN_fc_sfc_YYYYMMDD.grib2
# --------------------------------------------------------------------------------
# ONLY THESE VARIABLES are processed
# Maximum temperature at 2 metres since previous post-processing  mx2t        201        
# Minimum temperature at 2 metres since previous post-processing  mn2t        202        
# 10 metre wind gust since previous post-processing               10fg        49
# 10 metre eastward wind gust since previous post-processing  10efg       260646     
# 10 metre northward wind gust since previous post-processing  10nfg       260647     
# --------------------------------------------------------------------------------
#
# The script uses either the cdo operators cdo ensmin and cdo ensmax to
# to calculate these values or a python script
# 1. Extract the selected parameter to a temporary file using grib_filter, so the
#    cdo operator will act over these only
# 2. use the cdo operator or a python script over all the days of the given month
# After testing both, the cdo output is correct but the grib codes are wrong.
# Attempting to correct them with grib_set did not work after first attempt.
# Decided to use the python script instead. Leaving the cdo version below for reference

# These parameters require taking the max. The remaining parameter, 202, uses the min
# This list is used below to decide if using min or max in the calculation
max_param=(49 201 260646 260647)
type=fc
levtype=sfc
declare -A levtype_int
levtype_int[sfc]=103



YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM

if [ ! -d "$WDIR" ]; then
 echo "ERROR: data path $WDIR does not exist!"
 exit 1
fi


maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
date_end=${period}$MAXDAY
date_beg=${period}01

calc_with_cdo()
{
# calculate min or max per month using cdo
#this is for grib_set
declare -A snames

snames[49]="10fg"
snames[201]="mx2t"
snames[202]="mn2t"
snames[260646]="10efg"
snames[260647]="10nfg"
ml cdo
input_files=()
for date in $(seq -w $date_beg $date_end); do
  #echo "Doing $date"
  IN=$WDIR/daily_minmax_${origin}_${type}_${levtype}_${date}.grib2
   if [ ! -f $IN ]; then
     echo "ERROR: data stream incomplete! Date $date is missing: $IN"
     exit 1
   fi
tmpfile=$WDIR/${param}_${origin}_${date}.grib2
cat >  filter_var << EOF
if ( param == $param && levelType == ${levtype_int[$levtype]} )
{
  write "${tmpfile}";
}
EOF

grib_filter filter_var $IN
input_files+=("$tmpfile") # this creates the whole string for all the input files
done
OUT=$WDIR/monthly_mean_cdo_${origin}_${type}_${levtype}_$period.grib2
if [[ ${max_param[@]} =~ $param ]]
then
  echo "Calculating the maximum monthly value over all days for $param"
  cdo ensmax ${input_files[@]} $OUT
else
  echo "Calculating the minimum monthly value over all days for $param"
  cdo ensmin ${input_files[@]} $OUT
fi
echo "Removing temporary files"
rm ${input_files[@]}

#check the output, change the codes
grib_ls -p name,shortName,param $OUT

}


calc_with_python()
{
# calculate min or max per month using python
# First combine all grib files for the month in one, then use
# python to calculate monthly min or max

input_files=()
for date in $(seq -w $date_beg $date_end); do
  #echo "Doing $date"
  IN=$WDIR/daily_minmax_${origin}_${type}_${levtype}_${date}.grib2
   if [ ! -f "$IN" ]; then
     echo "ERROR: data stream incomplete! Date $date is missing: $IN"
     exit 1
   fi
   input_files+=("$IN") # this creates the whole string for all the input files
done
#this file contains all the min/max params for the whole month
tmpfile=$WDIR/tmp_daily_cat_${origin}_${type}_${levtype}.grib2
if [ ! -f "$tmpfile" ]; then
    cat "${input_files[@]}" > "$tmpfile" || fail "Could not combine daily min/max files"
else 
    echo "$tmpfile already created"
fi

input_files=()
for param in "${all_permitted[@]}"; do
  OUT=$WDIR/monthly_${param}_${origin}_${type}_${levtype}_$period.grib2
  echo "Doing $param"
  python3 "$minmax_script" "$tmpfile" "$OUT" "$param" "$origin" "$period" \
    || fail "Could not calculate monthly min/max for parameter $param"
  input_files+=("$OUT") # this creates the whole string for all the input files
done
rm "$tmpfile"
OUT=$WDIR/monthly_minmax_${origin}_${type}_${levtype}_$period.grib2
cat "${input_files[@]}" > "$OUT" || fail "Could not combine monthly min/max files"
rm "${input_files[@]}"
}

# run with either, compare later

# This one requires the param as 3rd argument in CLI
#calc_with_cdo

# This one simply loops over all of them in the function
calc_with_python


