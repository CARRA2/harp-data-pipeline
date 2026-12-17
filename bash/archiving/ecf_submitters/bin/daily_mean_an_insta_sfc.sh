#!/bin/bash
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

# BACKLOG for SFC levels, AN files
# All data is staged and retrieved once, then split into daily input files.
# The output is one file per day with all the daily means for the given level type

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

if [ "$#" -lt 2 ]; then
  fail "Usage: $0 YYYYMM ORIGIN [DAY_START DAY_END] --params PARAMS --expver VERSION --output-dir DIR --means-tools-dir DIR"
fi
period=$1
origin=$2
shift 2
explicit_params=""
explicit_expver=""
explicit_output=""
explicit_tools=""
days=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    --params|--expver|--output-dir|--means-tools-dir)
      option=$1
      [ "$#" -ge 2 ] && [ -n "$2" ] && [[ "$2" != --* ]] || fail "$option requires a value"
      case "$option" in
        --params) explicit_params=${2//,//} ;;
        --expver) explicit_expver=$2 ;;
        --output-dir) explicit_output=$2 ;;
        --means-tools-dir) explicit_tools=$2 ;;
      esac
      shift 2
      ;;
    --*) fail "Unknown option: $1" ;;
    *)
      [ "${#days[@]}" -lt 2 ] || fail "Expected at most two day arguments"
      days+=("$1")
      shift
      ;;
  esac
done
explicit_params=${explicit_params//,/\/}
[[ "$explicit_params" =~ ^[0-9]+(/[0-9]+)*$ ]] || fail "--params must contain numeric codes separated by commas or slashes"
[[ "$explicit_expver" =~ ^[a-zA-Z0-9]+$ ]] || fail "--expver must be alphanumeric"
[[ "$explicit_output" = /* ]] || fail "--output-dir must be an absolute directory"
[[ "$explicit_tools" = /* ]] || fail "--means-tools-dir must be an absolute directory"
readonly explicit_params explicit_expver explicit_output explicit_tools

module load ecmwf-toolbox eclib python3 || fail "Could not load runtime modules"
[ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"  
[ -x "$explicit_tools/grib_mean.x" ] || fail "Missing executable $explicit_tools/grib_mean.x"
source "$explicit_tools/utils.sh" || fail "Could not load utilities"
MEANS_OUTPUT=$explicit_output
gmean="$explicit_tools/grib_mean.x"
param=$explicit_params
expver=$explicit_expver
grib_checker="$(dirname "${BASH_SOURCE[0]}")/../../config/grib_limit_checker.py"
[[ "$param" =~ ^[0-9]+(/[0-9]+)*$ ]] || fail "Invalid or missing surface analysis parameters"
[[ "$expver" =~ ^[a-zA-Z0-9]+$ ]] || fail "Invalid experiment version"
class=rr
stream=oper
type=an  
step=3  
levtype=sfcus
levelist=off
#removed here static variables: 31/172/173/228002
#Also removed: 174008 (Surface runoff) and 260430 (Percolation), since they are accumulated
YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
maxday_month
day_beg=${days[0]:-01}
day_end=${days[1]:-$MAXDAY}

WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/SFC ; [[ ! -d $WDIR ]] && mkdir -p $WDIR
#get the date of yesterday for the start of the period
date_end=${period}${day_end}
date_beg=${period}${day_beg}

#Call the mars staging first...
alldates="$date_beg/TO/$date_end"
#param="all"
printf 'Effective settings: period=%s origin=%s params=%s expver=%s dates=%s output=%s mean_executable=%s\n' \
  "$period" "$origin" "$param" "$expver" "$alldates" "$MEANS_OUTPUT" "$gmean"
echo "Doing mars staging for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
if ! mars << eof
     stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof
then
  fail "MARS staging failed for $date_beg to $date_end"
fi

echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end"
period_file=$(mktemp "$WDIR/.${origin}_${type}_${levtype}_${date_beg}_${date_end}.XXXXXX") || {
  echo "ERROR: Failed to create temporary retrieval file in $WDIR" >&2
  exit 1
}
trap 'rm -f -- "$period_file"' EXIT
if ! mars << eof
     retrieve, $com, date=$alldates,time=0/to/21/by/3,target="$period_file", expect=any
eof
then
  echo "ERROR: MARS retrieval failed for $date_beg to $date_end" >&2
  exit 1
fi

# grib_filter appends to output files, so discard inputs from earlier runs first.
for date in $(seq -w $date_beg $date_end); do
  if ! rm -f -- "$WDIR/${origin}_${type}_${levtype}_${date}.grib2"; then
    echo "ERROR: Failed to remove existing daily input for $date" >&2
    exit 1
  fi
done
if ! grib_filter - "$period_file" << eof
write "$WDIR/${origin}_${type}_${levtype}_[dataDate].grib2";
eof
then
  echo "ERROR: Failed to split retrieved data into daily files" >&2
  exit 1
fi
if ! rm -f -- "$period_file"; then
  echo "ERROR: Failed to remove temporary retrieval file $period_file" >&2
  exit 1
fi
trap - EXIT

for date in $(seq -w $date_beg $date_end); do
  gfile=$WDIR/${origin}_${type}_${levtype}_${date}.grib2
  base=$(basename $gfile)
  mfile=$WDIR/daily_mean_${base}
  if python3 "$grib_checker" "$gfile"; then
    :
  else
    status=$?
    if [ "$status" -eq 3 ]; then
      if ! rm -f -- "$gfile" "$mfile"; then
        echo "ERROR: Failed to remove GRIB files with invalid limits for $date" >&2
        exit 1
      fi
      continue
    fi
    echo "ERROR: GRIB limit check failed for $gfile (status $status)" >&2
    exit "$status"
  fi
  #$gmean -k date,time -i $gfile -o $mfile -s date=$date,time=00,step=24 -n 8
  $gmean -k time,step -i $gfile -o $mfile -n 8  || { rm -f $mfile ; echo " WARNING: Failed to calculate daily mean for $gfile" ; }
  #ls -lh $mfile $gfile
  chmod 755 $mfile

done
#remove the temporary input files
rm -f $WDIR/${origin}_${type}_${levtype}_*.grib2

#move the daily means to the main path
mv $WDIR/daily_mean*grib2 $MEANS_OUTPUT/$origin/$YYYY/$MM/
rmdir $WDIR
