#!/usr/bin/env bash
# BACKLOG for PL levels, AN files
# All data is staged, retrieved and processed below. The output is one single file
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

module load ecmwf-toolbox eclib || fail "Could not load runtime modules"
[ -f "$explicit_tools/utils.sh" ] || fail "Missing $explicit_tools/utils.sh"
[ -x "$explicit_tools/grib_mean.x" ] || fail "Missing executable $explicit_tools/grib_mean.x"
source "$explicit_tools/utils.sh" || fail "Could not load utilities"
grib_checker="$(dirname "${BASH_SOURCE[0]}")/../../config/grib_limit_checker.py"
MEANS_OUTPUT=$explicit_output
gmean="$explicit_tools/grib_mean.x"
expver=$explicit_expver
param=$explicit_params

#SBATCH --mem-per-cpu=64GB
#SBATCH --time=48:00:00
#SBATCH --account=c3srrp
####SBATCH --account=$SBU_CARRA_MEANS

class=rr
stream=oper
type=an  
step=3  
levtype=pl

# Set the Internal Field Separator to "/"
IFS='/'
# Read the string into an array
read -ra all_params <<< "$param"
unset IFS #Otherwise this will fuck up my loops below

RE_WRITE=0 #for testing. Set to 1 if want to re-write the data
levelist="10/20/30/50/70/100/150/200/250/300/400/500/600/700/750/800/825/850/875/900/925/950/1000"

YYYY=$(substring $period 1 4)
MM=$(substring $period 5 6)
maxday_month
day_beg=${days[0]:-01}
day_end=${days[1]:-$MAXDAY}

YYYY=$(substring $period 1 4) #substring is parf ot the eclib tools
MM=$(substring $period 5 6)

WDIR=$MEANS_OUTPUT/$origin/$YYYY/$MM/PL ; [[ ! -d $WDIR ]] && mkdir -p $WDIR

maxday_month #from $HOME/bin/utils.sh, requires MM and YYYY to be set
#get the date of yesterday for the start of the period
date_end=${period}${day_end}
date_beg=${period}${day_beg}

#Call the mars staging first...
alldates="$date_beg/TO/$date_end"
#param="all"
echo "Doing mars staging for the period $date_beg to $date_end"
com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
 mars << eof
     stage, $com, date=$alldates,time=0000/0300/0600/0900/1200/1500/1800/2100
eof
echo "Doing mars retrieval and means calculation for the period $date_beg to $date_end"
for date in $(seq -w $date_beg $date_end); do
for param in "${all_params[@]}"; do
    #1. pull the data
    #gfile=$WDIR/${origin}_${type}_${levtype}_${date}.grib2
    gfile=$WDIR/${origin}_${type}_${levtype}_${date}_${param}.grib2

    if [[ -f $gfile ]] && [[ $RE_WRITE == 0 ]] ; then
     echo "$gfile is already downloaded"
     else
     echo "Going to pull the data for $gfile"

      ydat=$(newdate -D $date -1)
     com="origin=$origin,expver=$expver,class=$class,stream=$stream,type=$type,step=$step,levtype=$levtype,levelist=$levelist,param=$param"
     mars << eof
     retrieve, $com, date=$date,time=0/to/21/by/3,target="$gfile"
eof
   fi #if loop to decide if pull out file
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
  $gmean -k time,step -i $gfile -o $mfile -n 8 || { rm -f "$mfile"; echo " WARNING: Failed to calculate daily mean for $gfile"; }
  #ls -lh $mfile $gfile
  chmod 755 $mfile

done #param
done #date

#remove the temporary input files
rm -f $WDIR/${origin}_${type}_${levtype}_*.grib2
