#!/bin/bash

## script for amending CARRA GRIB headers for daily mean, analyses and then archiving data to MARS

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

[ "$#" -ge 2 ] || fail "Usage: $0 YYYYMM ORIGIN [--data-dir DIR --means-tools-dir DIR --dbase DATABASE --expver VERSION --levels 'sfc hl ml pl' --params-LEVEL PARAMS] [--merge-daily-params]"
PERIOD=$1
ORIGIN=$2
explicit_period=$PERIOD
explicit_origin=$ORIGIN
shift 2
explicit_data=""
explicit_tools=""
explicit_dbase=""
explicit_expver=""
explicit_levels=""
declare -A explicit_params
use_explicit=false
merge_daily_params=false
while [ "$#" -gt 0 ]; do
  case "$1" in
    --merge-daily-params)
      merge_daily_params=true
      use_explicit=true
      shift
      ;;
    --data-dir|--means-tools-dir|--dbase|--expver|--levels|--params-sfc|--params-hl|--params-ml|--params-pl)
      option=$1
      [ "$#" -ge 2 ] && [ -n "$2" ] && [[ "$2" != --* ]] || fail "$option requires a value"
      case "$option" in
        --data-dir) explicit_data=$2 ;;
        --means-tools-dir) explicit_tools=$2 ;;
        --dbase) explicit_dbase=$2 ;;
        --expver) explicit_expver=$2 ;;
        --levels) explicit_levels=$2 ;;
        --params-*) explicit_params[${option#--params-}]=${2//,//} ;;
      esac
      use_explicit=true
      shift 2
      ;;
    *) fail "Unknown argument: $1" ;;
  esac
done
if [ "$use_explicit" = true ]; then
  [[ "$explicit_period" =~ ^[0-9]{4}(0[1-9]|1[0-2])$ ]] || fail "PERIOD must be YYYYMM with a valid month"
  case "$explicit_origin" in no-ar-ce|no-ar-cw|no-ar-pa) ;; *) fail "Unsupported origin: $explicit_origin" ;; esac
  [[ "$explicit_data" = /* ]] || fail "--data-dir must be an absolute directory"
  [[ "$explicit_tools" = /* ]] || fail "--means-tools-dir must be an absolute directory"
  [[ "$explicit_dbase" =~ ^[a-zA-Z0-9_-]+$ ]] || fail "--dbase is missing or invalid"
  [[ "$explicit_expver" =~ ^[a-zA-Z0-9]+$ ]] || fail "--expver is missing or invalid"
  [ -n "$explicit_levels" ] || fail "--levels is required"
  for level in $explicit_levels; do
    case "$level" in sfc|hl|ml|pl) ;; *) fail "Unsupported analysis level: $level" ;; esac
    [[ "${explicit_params[$level]:-}" =~ ^[0-9]+(/[0-9]+)*$ ]] || fail "Missing or invalid --params-$level"
  done
fi
readonly explicit_period explicit_origin explicit_data explicit_tools explicit_dbase explicit_expver explicit_levels explicit_params use_explicit merge_daily_params

if [ "$use_explicit" = true ]; then
  module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
  [ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
  source "$explicit_tools/utils.sh" || fail "Could not load utilities"
  PERIOD=$explicit_period
  ORIGIN=$explicit_origin
  MEANS_OUTPUT_FAC2=$explicit_data
  DBASE=$explicit_dbase
  CARRA_MARS_EXPVER=$explicit_expver
  CARRA_SELECTED_LEVELS=$explicit_levels
else
  ECFPROJ_LIB="${ECFPROJ_LIB:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../../ecf_submitters" && pwd)}"
  if [ -f ./env.sh ]; then source ./env.sh || fail "Could not load ./env.sh"
  else source "$ECFPROJ_LIB/share/config/config.aa" || fail "Could not load system configuration"; fi
  if [ -f ./load_eccodes.sh ]; then source ./load_eccodes.sh || fail "Could not load ecCodes environment"
  else source "$ECFPROJ_LIB/../load_eccodes.sh" || fail "Could not load ecCodes environment"; fi
  . "$(dirname "${BASH_SOURCE[0]}")/../../config/apply_mars_overrides.sh" || fail "Could not apply MARS overrides"
  ml eclib || fail "Could not load eclib"
fi

#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS


#find_differences()
#{
#
## Convert the strings into arrays
#IFS='/' read -ra ARRAY1 <<< "$CARRA_PAR_AN_SFC"
#IFS='/' read -ra ARRAY2 <<< "$CARRA_PAR_AN_SFC_ARXIV"
#
## Compare arrays element by element
#for i in "${!ARRAY1[@]}"; do
#    if [ "${ARRAY1[$i]}" != "${ARRAY2[$i]}" ]; then
#        echo "Position $i differs:"
#        echo "CARRA_PAR_AN_SFC: ${ARRAY1[$i]}"
#        echo "CARRA_PAR_AN_SFC_ARXIV: ${ARRAY2[$i]}"
#        echo "---"
#    fi
#done
#unset IFS
#
#}

extract_param()
{
FILT_FILE=$WRK/tmp_${LEVTYPE}_${PARAM}_${DATE}.grib2
cat >  filter_var_${PERIOD}_${LEVTYPE} << EOF
if ( param == $PARAM )
{
  write "${FILT_FILE}";
}
EOF
rm -f -- "$FILT_FILE" || fail "Could not remove previous extracted parameter file"
grib_filter "filter_var_${PERIOD}_${LEVTYPE}" "$FILE" || fail "Could not extract $PARAM from $FILE"
}

archive_param()
{
REQUEST_FILE="$WRK/archive_request_${PERIOD}_${ORIGIN}_${LEVTYPE}.txt"
cat > "$REQUEST_FILE" << EOF || fail "Could not write MARS request to $REQUEST_FILE"
    ARCHIVE,
    CLASS      = RR,
    TYPE       = AN,
    STREAM     = DAME,
    ORIGIN     = $ORIGIN,
    EXPVER     = ${CARRA_MARS_EXPVER:-prod},
    LEVELIST   = $REQUEST_LEVELS,
    LEVTYPE    = $LEVTYPE,
    PARAM      = $PARAM_LIST,
    DATE       = $REQUEST_FIRST_DATE/to/$REQUEST_LAST_DATE,
    TIME       = 0000,
    STEP       = 0,
    SOURCE     = "$ARCHIVE_FILE",
    DISP       = N,
    DATABASE   = $DBASE,
    EXPECT     = $EXPECT
EOF
}

error_log()
{
ERROR_LOG=errors_${PERIOD}_${ORIGIN}.txt
if [ ! -f "$ERROR_LOG" ]; then
    touch "$ERROR_LOG" || fail "Could not create $ERROR_LOG"
fi

if echo "$OUT" | grep -q "ERROR"; then
    # Capture the error message
    error_message=$(echo "$OUT" | grep "ERROR")
    
    echo "An error occurred:"
    echo "$error_message"
    
    # Optionally, you can write the error to a file
    echo "$error_message" >> "$ERROR_LOG"
    fail "MARS reported an error archiving $LEVTYPE for $REQUEST_FIRST_DATE to $REQUEST_LAST_DATE"
    
    # Exit with a non-zero status to indicate an error
    # exit 1
    
else
    echo "Archival of $LEVTYPE completed successfully."
    # Optionally, you can do something with the successful output
    #echo "$output"
fi
}

YYYY=$(substring $PERIOD 1 4) #substring is parf ot the eclib tools
MM=$(substring $PERIOD 5 6)
maxday_month # gives MAXDAY, requires MM and YYYY to be set
date_beg=${PERIOD}01
date_end=${PERIOD}${MAXDAY}
ENDHOUR=21

RULES="$(dirname "${BASH_SOURCE[0]}")/grb_head_chng_daily_mean_an_rules"
RULED=grb_head_chng_daily_mean_an_rules_${PERIOD}_${ORIGIN}
ENDYEAR=${date_beg:0:4}
ENDMONTH=${date_beg:4:2}
PATH_DATA=$MEANS_OUTPUT_FAC2/$ORIGIN/$ENDYEAR/$ENDMONTH
WRK=$MEANS_OUTPUT_FAC2/$ORIGIN/$ENDYEAR/$ENDMONTH/archive_daily_an
mkdir -p "$WRK" || fail "Could not create archive work directory"

echo "Processing an/insta for $PERIOD of $ORIGIN in $PATH_DATA"
printf 'Effective settings: period=%s origin=%s levels=%s expver=%s database=%s data=%s explicit=%s\n' \
  "$PERIOD" "$ORIGIN" "${CARRA_SELECTED_LEVELS:-sfc hl ml pl}" "${CARRA_MARS_EXPVER:-prod}" "$DBASE" "$MEANS_OUTPUT_FAC2" "$use_explicit"

for LEVTYPE in ${CARRA_SELECTED_LEVELS:-sfc hl ml pl}; do
ARCHIVE_FILES=()
ARCHIVE_PARAMS=()
declare -A ARCHIVE_PARAMS_SEEN=()
REQUEST_LEVELS=""
REQUEST_FIRST_DATE=""
REQUEST_LAST_DATE=""
if [ "$use_explicit" = true ]; then
  SELECTED_PARAMS=${explicit_params[$LEVTYPE]}
else
case "$LEVTYPE" in
  sfc) SELECTED_PARAMS=$CARRA_PAR_AN_SFC ;;
  hl) SELECTED_PARAMS=$CARRA_PAR_AN_HL ;;
  ml) SELECTED_PARAMS=$CARRA_PAR_AN_ML ;;
  pl) SELECTED_PARAMS=$CARRA_PAR_AN_PL ;;
esac
fi
echo "Doing level $LEVTYPE"
echo "Effective parameters: level=$LEVTYPE params=$SELECTED_PARAMS"
#PATH_DATA=$MEANS_OUTPUT/$ORIGIN/$ENDYEAR/$ENDMONTH/${LEVTYPE^^}
for DATE in $(seq -w $date_beg $date_end); do
  echo "Processing $DATE"
  DDATE=$DATE
  DTIME=0
  ENDYEAR=${DATE:0:4}
  ENDMONTH=${DATE:4:2}
  ENDDAY=${DATE:6:2}
  cp "$RULES" "$RULED" || fail "Could not copy GRIB header rules"
  sed -i -e "s/DDATE/$DDATE/" -e "s/DTIME/$DTIME/" -e "s/ENDYEAR/$ENDYEAR/" \
    -e "s/ENDMONTH/$ENDMONTH/" -e "s/ENDDAY/$ENDDAY/" -e "s/ENDHOUR/$ENDHOUR/" "$RULED" || fail "Could not prepare GRIB header rules"

  FILE="$PATH_DATA/daily_mean_${ORIGIN}_an_${LEVTYPE}_${DATE}.grib2"
  if [ "$merge_daily_params" = true ] && [ "$LEVTYPE" != sfc ]; then
    IFS='/' read -ra INPUT_PARAMS <<< "$SELECTED_PARAMS"
    INPUT_FILES=()
    for PARAM in "${INPUT_PARAMS[@]}"; do
      INPUT="$PATH_DATA/${LEVTYPE^^}/daily_mean_${ORIGIN}_an_${LEVTYPE}_${DATE}_${PARAM}.grib2"
      [ -f "$INPUT" ] || fail "Missing daily mean parameter file: $INPUT"
      INPUT_FILES+=("$INPUT")
    done
    FILE="$WRK/merged_${LEVTYPE}_${DATE}.grib2"
    cat -- "${INPUT_FILES[@]}" > "$FILE" || fail "Could not merge daily mean parameter files for $LEVTYPE $DATE"
  fi
  if [ ! -f "$FILE" ]; then
    [ "$merge_daily_params" = false ] || fail "Missing daily mean: $FILE"
    echo "WARNING: Missing daily mean: $FILE"
    continue
  fi
    #extract all parameters and change the headers separately
     PARAMS=$(grib_ls -p param "$FILE") || fail "Could not read parameters from $FILE"
     PARAMS=$(echo "$PARAMS" | sort -u | grep -v messages | grep -v grib2 | grep -v para | sort -n)
     OUT=$(grib_ls -p level "$FILE") || fail "Could not read levels from $FILE"
     OUT=$(echo "$OUT" | sort -u | grep -v messages | grep -v grib2 | grep -v lev | sort -n)
     LEVELS=$(echo $OUT | sed "s# #/#g")
     [ -n "$LEVELS" ] || fail "Could not determine levels from $FILE"
     if [ -z "$REQUEST_LEVELS" ]; then
       REQUEST_LEVELS=$LEVELS
     elif [ "$REQUEST_LEVELS" != "$LEVELS" ]; then
       fail "Inconsistent level lists for $LEVTYPE: $REQUEST_LEVELS and $LEVELS in $FILE"
     fi
    for PARAM in ${PARAMS}; do
      if [ -n "${CARRA_SELECTED_LEVELS:-}" ] && [[ "/$SELECTED_PARAMS/" != *"/$PARAM/"* ]]; then
        continue
      fi
      extract_param
      echo "Extracted $PARAM from $FILE to $FILT_FILE"

      FILB="${FILT_FILE%.grib2}_new.grib2"
      echo "Updating the headers in $FILT_FILE. Writing to $FILB"
      grib_filter -o "$FILB" "$RULED" "$FILT_FILE" || fail "Could not update headers for $PARAM"
      ARCHIVE_FILES+=("$FILB")
      case "$PARAM" in
        173) LOCAL_PARAM=235244 ;;
        260649) LOCAL_PARAM=263006 ;;
        *) LOCAL_PARAM=$PARAM ;;
      esac
      if [ -z "${ARCHIVE_PARAMS_SEEN[$LOCAL_PARAM]+x}" ]; then
        ARCHIVE_PARAMS_SEEN[$LOCAL_PARAM]=1
        ARCHIVE_PARAMS+=("$LOCAL_PARAM")
      fi
      if [ -z "$REQUEST_FIRST_DATE" ]; then
        REQUEST_FIRST_DATE=$DATE
      fi
      REQUEST_LAST_DATE=$DATE
    done # PARAM

done #DATE

if [ "${#ARCHIVE_FILES[@]}" -eq 0 ]; then
  [ "$merge_daily_params" = false ] || fail "No processed files to archive for $LEVTYPE in $PERIOD"
  echo "WARNING: No processed files to archive for $LEVTYPE in $PERIOD"
  continue
fi

ARCHIVE_FILE="$WRK/daily_mean_${ORIGIN}_an_${LEVTYPE}_${PERIOD}.grib2"
cat -- "${ARCHIVE_FILES[@]}" > "$ARCHIVE_FILE" || fail "Could not concatenate processed files for $LEVTYPE"
EXPECT=$(grib_count "$ARCHIVE_FILE") || fail "Could not count messages in $ARCHIVE_FILE"
PARAM_LIST=$(IFS=/; printf '%s' "${ARCHIVE_PARAMS[*]}")
archive_param
OUT=$(mars < "$REQUEST_FILE") || fail "MARS failed archiving $LEVTYPE to $DBASE: $OUT"
error_log

echo "Removing temporary file $RULED"
rm "$RULED"
done #level type

echo "Removing temporary directory $WRK"
rm -rf -- "$WRK"
