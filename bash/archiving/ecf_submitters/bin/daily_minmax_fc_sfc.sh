#!/bin/bash
# BACKLOG for SFC levels, FC files
# All data is staged, retrieved and processed below. The output is one single file
# The output is one file per day with all the daily means for the given level type

# This file processes a few surface parameters not found in the analysis files.
# They are all min/max or some sort. The daily mean of the day is based on the
# min or max or the corresponding variable. See below for details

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
        --params) explicit_params=$2 ;;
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
IFS=/ read -ra selected_params <<< "$explicit_params"
for selected_param in "${selected_params[@]}"; do
  case "$selected_param" in
    201|202|228029) ;;
    *) fail "Unsupported min/max parameter: $selected_param" ;;
  esac
done
readonly explicit_params explicit_expver explicit_output explicit_tools

module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
[ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
source "$explicit_tools/utils.sh" || fail "Could not load utilities"
MEANS_OUTPUT=$explicit_output
param=$explicit_params
expver=$explicit_expver


#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

class=rr
stream=oper
type=fc
step="1/2/3"
levtype=sfc
levelist=off
#these are the only insta params apperaring exclusively in fc files. Removed the static ones
#Currently considering only the min/max variables below:
#10m eastward wind gust since previous post-processing. CODE: 260646
#10m northward wind gust since previous post-processing. CODE: 260647
#10m wind gust since previous post-processing:          CODE: 49
#Maximum 2m temperature since previous post-processing  CODE: 201 
#Minimum 2m temperature since previous post-processing  CODE: 202

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)
maxday_month
day_beg=${days[0]:-01}
day_end=${days[1]:-$MAXDAY}

WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM
mkdir -p -- "$WDIR" || fail "Could not create output directory $WDIR"

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
#get the date of yesterday for the start of the period
date_end=${period}${day_end}
date_beg=${period}${day_beg}

#Call the mars staging first...
alldates="$date_beg/TO/$date_end"
printf 'Effective settings: period=%s origin=%s params=%s expver=%s dates=%s output=%s\n' \
  "$period" "$origin" "$param" "$expver" "$alldates" "$MEANS_OUTPUT"
#param="all"
echo "Doing mars staging for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
 mars << eof
     stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof

echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end"
for date in $(seq -w $date_beg $date_end); do
    #writing the codes explicitly below, since I will use max or min depending on the variable
    #merging everything in one file at the end, since I do not want to re-write the variables
    # (maybe there is a way to do that)

    minmax_files=()
    if [[ "/$param/" == */201/* ]]; then
    g_tmax=$WDIR/201_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=201,time=0000/0300/0600/0900/1200/1500/1800/2100,step=1/2/3"
     mars << eof
     retrieve, $com,fieldset=max2t
     compute, formula="max(max2t)",
     target="$g_tmax"
eof
    minmax_files+=("$g_tmax")
    fi

    #tmin
    if [[ "/$param/" == */202/* ]]; then
    g_tmin=$WDIR/202_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=202,time=0000/0300/0600/0900/1200/1500/1800/2100,step=1/2/3"
     mars << eof
     retrieve, $com,fieldset=min2t
     compute, formula="min(min2t)",
     target="$g_tmin"
eof
    minmax_files+=("$g_tmin")
    fi

    #10m wind gust
    if [[ "/$param/" == */228029/* ]]; then
    g_wg=$WDIR/228029_${origin}_${type}_${levtype}_${date}.grib2
    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=228029,time=0000/0300/0600/0900/1200/1500/1800/2100,step=1/2/3"
    #com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=228029,time=0000/0300/0600/0900/1200/1500/1800/2100,step=3/4/5"
     mars << eof
     retrieve, $com,fieldset=10fg
     compute, formula="max(10fg)",
     target="$g_wg"
eof
    minmax_files+=("$g_wg")
    fi
#
#    #10m eastward wind gust
#    g_wge=$WDIR/260646_${origin}_${type}_${levtype}_${date}.grib2
#    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=260646,time=0000/0300/0600/0900/1200/1500/1800/2100,step=1/2/3"
#     mars << eof
#     retrieve, $com,fieldset=10efg
#     compute, formula="max(10efg)",
#     target="$g_wge"
#eof
#
#    #10m northward wind gust
#    g_wgn=$WDIR/260647_${origin}_${type}_${levtype}_${date}.grib2
#    com="origin=$origin,date=$date,expver=$expver,class=$class,stream=$stream,type=$type,levtype=$levtype,levelist=$levelist,param=260647,time=0000/0300/0600/0900/1200/1500/1800/2100,step=1/2/3"
#     mars << eof
#     retrieve, $com,fieldset=10nfg
#     compute, formula="max(10nfg)",
#     target="$g_wgn"
#eof
    gfile=$WDIR/${origin}_${type}_${levtype}_${date}.grib2
    base=$(basename "$gfile")
    mfile=$WDIR/daily_minmax_${base}
    cat "${minmax_files[@]}" > "$mfile"
  chmod 755 "$mfile"

done

#remove the temporary files
rm -f "$WDIR"/201_${origin}_${type}_${levtype}_*.grib2
rm -f "$WDIR"/202_${origin}_${type}_${levtype}_*.grib2
