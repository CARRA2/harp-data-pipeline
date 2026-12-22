#!/bin/bash
# BACKLOG for SFC levels, SUM of ACCUMULATED variables in FC files
# Maybe here only makes sense to include the precipitation?
# All data is staged, retrieved and processed below. The output is one single file
# The output is one file per day with all the daily means for the given level type
fail() {
  echo "ERROR: $*" >&2
  exit 1
}

if [ "$#" -lt 2 ]; then
  fail "Usage: $0 YYYYMM ORIGIN [PARAM [DAY_START DAY_END]] --params PARAMS --expver VERSION --output-dir DIR --means-tools-dir DIR"
fi
period=$1
origin=$2
shift 2
explicit_params=""
explicit_expver=""
explicit_output=""
explicit_tools=""
positionals=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    --params|--expver|--output-dir|--means-tools-dir)
      option=$1
      [ "$#" -ge 2 ] && [ -n "$2" ] && [[ "$2" != --* ]] || fail "$option requires a value"
      case "$option" in
        --params) explicit_params=$2 ;;
        --expver) explicit_expver=$2 ;;
        --output-dir) explicit_output=$2 ;;
        --means-tools-dir) explicit_tools=$2 ;;
      esac
      shift 2
      ;;
    --*) fail "Unknown option: $1" ;;
    *)
      [ "${#positionals[@]}" -lt 3 ] || fail "Expected at most a parameter and two day arguments"
      positionals+=("$1")
      shift
      ;;
  esac
done
explicit_params=${explicit_params//,/\/}
[[ "$explicit_params" =~ ^[0-9]+(/[0-9]+)*$ ]] || fail "--params must contain numeric codes separated by commas or slashes"
[[ "$explicit_expver" =~ ^[a-zA-Z0-9]+$ ]] || fail "--expver must be alphanumeric"
[[ "$explicit_output" = /* ]] || fail "--output-dir must be an absolute directory"
[[ "$explicit_tools" = /* ]] || fail "--means-tools-dir must be an absolute directory"
param=${positionals[0]:-}
if [ -n "$param" ]; then
  [[ "$param" =~ ^[0-9]+$ ]] || fail "PARAM must be a numeric code"
  [[ "/$explicit_params/" == *"/$param/"* ]] || fail "PARAM must be included in --params"
fi
readonly explicit_params explicit_expver explicit_output explicit_tools

module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
[ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
source "$explicit_tools/utils.sh" || fail "Could not load utilities"
MEANS_OUTPUT=$explicit_output
params=$explicit_params
expver=$explicit_expver
param=${positionals[0]:-}


#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

class=rr
stream=oper
type=fc
step=3  
levtype=sfc
#This list I got from the google doc in https://docs.google.com/document/d/1rULkNAdFGBgzksslRGZNvhwB03xR8vkWrEozhMS6dgM/edit#
RE_WRITE=0 #for testing. Set to 1 if want to re-write the data

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
if [ "${#positionals[@]}" -le 1 ]; then
maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
day_beg=01
day_end=$MAXDAY
echo "Processing the whole period: $day_beg to $day_end"
else
[ "${#positionals[@]}" -eq 3 ] || fail "Provide both DAY_START and DAY_END"
day_beg=${positionals[1]}
day_end=${positionals[2]}
echo "Processing only days: $day_beg to $day_end"
fi


WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/SUMS
mkdir -p -- "$WDIR" || fail "Could not create output directory $WDIR"

#get the date of yesterday for the start of the period
date_end=${period}${day_end}
date_beg=${period}${day_beg}
date_ydat=$(newdate -D ${period}${day_beg} -1)

#Call the mars staging first...
alldates="$date_ydat/TO/$date_end"
printf 'Effective settings: period=%s origin=%s params=%s expver=%s dates=%s output=%s\n' \
  "$period" "$origin" "$params" "$expver" "$alldates" "$MEANS_OUTPUT"
#param="all"
echo "Doing mars staging for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,param=$params"
 mars << eof
     stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof



do_all_params()
{
# Set the Internal Field Separator to "/"
IFS='/'
# Read the string into an array
read -ra PARAMS <<< "$params"
# Reset IFS to default (whitespace)
unset IFS

for param in ${PARAMS[@]}; do
echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end for $param"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,param=$param"
for date in $(seq -w $date_beg $date_end); do
    #1. pull the data
    gfile=$WDIR/daily_sum_${origin}_${type}_${levtype}_${date}_${param}.grib2
    if [[ -f $gfile ]] && [[ $RE_WRITE == 0 ]] ; then
     echo "$gfile is already downloaded"
     else 
     echo "Going to pull the data for $gfile"
      ydat=$(newdate -D $date -1)
     #Following internal discussion, for param M
     #acc24(N) = acc0to6 + acc6to18 + acc18to24   where
     #acc0to6 = M(N-1;Z=12;t=18) - M(N-1;Z=12;t=12)
     #acc6to18 = M(N,Z=0,t=18) - M(N,Z=0,t=06)
     #acc18to24 = M(N,Z=12,t=12) - M(N,Z=12,t=06)
     mars << eof
     retrieve, $com, date=$ydat,time=12,step=18,fieldset=yd_12_18
     retrieve, $com, date=$ydat,time=12,step=12,fieldset=yd_12_12
     retrieve, $com, date=$date,time=00,step=18,fieldset=td_00_18
     retrieve, $com, date=$date,time=00,step=06,fieldset=td_00_06
     retrieve, $com, date=$date,time=12,step=12,fieldset=td_12_12
     retrieve, $com, date=$date,time=12,step=06,fieldset=td_12_06
     compute, formula="(yd_12_18 - yd_12_12) + (td_00_18 - td_00_06) + (td_12_12 - td_12_06)",
     target="$gfile"
eof
     fi

    chmod 755 "$gfile"
done #day

done #parameter

}

do_one_param()
{
echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end for $param"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,param=$param"
for date in $(seq -w $date_beg $date_end); do
    #1. pull the data
    gfile=$WDIR/daily_sum_${origin}_${type}_${levtype}_${date}_${param}.grib2
    if [[ -f $gfile ]] && [[ $RE_WRITE == 0 ]] ; then
     echo "$gfile is already downloaded"
     else 
     echo "Going to pull the data for $gfile"
      ydat=$(newdate -D $date -1)
     #Following internal discussion, for param M
     #acc24(N) = acc0to6 + acc6to18 + acc18to24   where
     #acc0to6 = M(N-1;Z=12;t=18) - M(N-1;Z=12;t=12)
     #acc6to18 = M(N,Z=0,t=18) - M(N,Z=0,t=06)
     #acc18to24 = M(N,Z=12,t=12) - M(N,Z=12,t=06)
     mars << eof
     retrieve, $com, date=$ydat,time=12,step=18,fieldset=yd_12_18
     retrieve, $com, date=$ydat,time=12,step=12,fieldset=yd_12_12
     retrieve, $com, date=$date,time=00,step=18,fieldset=td_00_18
     retrieve, $com, date=$date,time=00,step=06,fieldset=td_00_06
     retrieve, $com, date=$date,time=12,step=12,fieldset=td_12_12
     retrieve, $com, date=$date,time=12,step=06,fieldset=td_12_06
     compute, formula="(yd_12_18 - yd_12_12) + (td_00_18 - td_00_06) + (td_12_12 - td_12_06)",
     target="$gfile"
eof
     fi

    chmod 755 "$gfile"
done #day
}

if [ -z $param ]; then
  echo "Doing all set of params"
  do_all_params
else
  echo "Doing $param"
  do_one_param
fi
