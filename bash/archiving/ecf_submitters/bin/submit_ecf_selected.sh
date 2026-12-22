#!/usr/bin/env bash

# submit_ecf_selected.sh - Selective ECF Suite Submission Script
# 
# This script allows you to submit only selected types of climate means
# for specific parameters and periods, providing more control than the
# full suite submission.
#
# Author: Based on submit_ecf_suite.sh
# Usage: ./submit_ecf_selected.sh [OPTIONS]

# Set default values
DEFAULT_SUITE_NAME="carra2_selected"
DEFAULT_NBATCH=4
DEFAULT_CONFIG="means"

# Function to display usage information
usage() {
    cat << EOF
Usage: $0 [OPTIONS]

DESCRIPTION:
    Submit selected ECF climate means processing tasks with customizable parameters.
    This script provides fine-grained control over which climate means to process,
    allowing you to select specific parameter types and customize processing options.

REQUIRED OPTIONS (choose one):
    -p, --period YYYYMM        Single period to process (e.g., 202301)
    --period-start YYYYMM      First month in an inclusive range
    --period-end YYYYMM        Last month in an inclusive range

PROCESSING TYPE OPTIONS (at least one required):
    --daily-sums               Process daily sums of accumulated variables (FC)
    --monthly-sums             Process monthly means of daily sums
    --daily-means-an           Process daily means of analysis instantaneous variables
    --daily-means-fc           Process daily means of forecast variables
    --monthly-means-an         Process monthly means of analysis variables
    --daily-minmax             Process daily min/max of forecast variables
    --monthly-minmax           Process monthly min/max variables

PARAMETER SELECTION OPTIONS:
    --params-sfc PARAMS        Custom surface parameters (comma or slash separated)
    --params-ml PARAMS         Custom model level parameters (comma or slash separated)
    --params-pl PARAMS         Custom pressure level parameters (comma or slash separated)
    --params-hl PARAMS         Custom height level parameters (comma or slash separated)
    --params-acc PARAMS        Custom accumulated parameters (comma or slash separated)
    --params-fc-sfc PARAMS     Custom forecast surface parameters (comma or slash separated)

CONFIGURATION OPTIONS:
    -n, --suite-name NAME      Name for the ECF suite (default: $DEFAULT_SUITE_NAME)
    -b, --nbatch NUMBER        Number of batches for parallel processing (default: $DEFAULT_NBATCH)
    -c, --config CONFIG        System configuration (default: $DEFAULT_CONFIG)
    -t, --time HHMM            Timed suites are not available in this checkout
    -s, --streams STREAMS      Comma-separated list of streams (default: from env)
    --force                    Force replace existing suite
    --expver VERSION           Experiment version (prod, 0002)
    --dbase DATABASE           MARS archival database (default: DBASE environment variable or marser)
    --max-period-batches N     Maximum concurrent months (default: 1)

EXAMPLES:
    # Process daily sums and monthly means for default parameters
    $0 -p 202301 --daily-sums --monthly-sums

    # Process a year, at most two months at a time
    $0 --period-start 202301 --period-end 202312 --max-period-batches 2 --monthly-means-an

    # Process only daily sums with custom accumulated parameters
    $0 -p 202301 --daily-sums --params-acc "47,146,169,175"

    # Process daily means for surface with custom parameters and 6 batches
    $0 -p 202301 --daily-means-an --params-sfc "31,34,78,79" -b 6

    # Use a custom suite name
    $0 -p 202301 --daily-sums --monthly-sums -n "my_custom_suite"

    # Process all types with default parameters
    $0 -p 202301 --daily-sums --monthly-sums --daily-means-an --monthly-means-an

NOTES:
    - Parameters can be specified as comma-separated (31,34,78) or slash-separated (31/34/78)
    - If no custom parameters are specified, configured defaults will be used
    - The script will create necessary batch ECF files automatically
    - Use --force to replace an existing suite with the same name

EOF
}

# Function to convert comma-separated to slash-separated parameters
normalize_params() {
    echo "$1" | sed 's/,/\//g'
}

# Function to validate period format
validate_period() {
    if [[ ! "$1" =~ ^[0-9]{6}$ ]] || (( 10#${1:0:4} == 0 || 10#${1:4:2} < 1 || 10#${1:4:2} > 12 )); then
        echo "Error: Period must be a valid YYYYMM month (e.g., 202301)" >&2
        exit 1
    fi
}

# Function to create a custom create_suite.py that only includes selected tasks
create_custom_suite_script() {
    local temp_suite=$(mktemp --suffix=.py)

    cat > "$temp_suite" << 'EOF'
import os, sys
#import time, datetime
from datetime import datetime, timedelta
import time
from time import gmtime as gmtime
from time import strftime as tstrftime
import getpass
import argparse

import ecflow as ec

# System configuration
ECFPROJ_LIB = os.environ["ECFPROJ_LIB"]
ECFPROJ_CONFIG = os.environ["ECFPROJ_CONFIG"]
ECFPROJ_WORK   = os.environ["ECFPROJ_WORK"]

# Common
EXP = os.environ['EXP']
CLUSTER = os.environ['HOSTNAME']
USER = os.environ["USER"]
ECF_HOST = os.environ["ECF_HOST"]
ECF_PORT = os.environ["ECF_PORT"]

# Force replace suite
FORCE = os.environ["FORCE"]

# Start YMD/HH
CARRA_PERIOD = os.environ["CARRA_PERIOD"]
MEANS_SCR = os.environ["MEANS_SCR"]

CARRA_PAR_FC_ACC = os.environ["CARRA_PAR_FC_ACC"]

# List of streams to process
get_streams = os.getenv('ECFPROJ_STREAMS')
if "," in get_streams:
    ecfproj_streams = get_streams.split(",")
else:
    ecfproj_streams = [get_streams]

print(f"Doing {ecfproj_streams}")

# Get selected processing types from environment
SELECTED_DAILY_SUMS = os.getenv('SELECTED_DAILY_SUMS', 'false').lower() == 'true'
SELECTED_MONTHLY_SUMS = os.getenv('SELECTED_MONTHLY_SUMS', 'false').lower() == 'true'
SELECTED_DAILY_MEANS_AN = os.getenv('SELECTED_DAILY_MEANS_AN', 'false').lower() == 'true'
SELECTED_DAILY_MEANS_FC = os.getenv('SELECTED_DAILY_MEANS_FC', 'false').lower() == 'true'
SELECTED_MONTHLY_MEANS_AN = os.getenv('SELECTED_MONTHLY_MEANS_AN', 'false').lower() == 'true'
SELECTED_DAILY_MINMAX = os.getenv('SELECTED_DAILY_MINMAX', 'false').lower() == 'true'
SELECTED_MONTHLY_MINMAX = os.getenv('SELECTED_MONTHLY_MINMAX', 'false').lower() == 'true'

print(f"Selected processing types:")
print(f"  Daily sums: {SELECTED_DAILY_SUMS}")
print(f"  Monthly sums: {SELECTED_MONTHLY_SUMS}")
print(f"  Daily means AN: {SELECTED_DAILY_MEANS_AN}")
print(f"  Daily means FC: {SELECTED_DAILY_MEANS_FC}")
print(f"  Monthly means AN: {SELECTED_MONTHLY_MEANS_AN}")
print(f"  Daily minmax: {SELECTED_DAILY_MINMAX}")
print(f"  Monthly minmax: {SELECTED_MONTHLY_MINMAX}")

defs = ec.Defs()
suite = defs.add_suite(EXP)
suite.add_variable("USER",           USER)
suite.add_variable("ECFPROJ_LIB",       ECFPROJ_LIB)
suite.add_variable("ECFPROJ_CONFIG",     ECFPROJ_CONFIG)
suite.add_variable("EXP",            EXP)
suite.add_variable("ECF_HOME",       "%s"%ECFPROJ_WORK)
suite.add_variable("ECF_INCLUDE",    "%s/share/ecf"%ECFPROJ_LIB)
suite.add_variable("ECF_FILES",      "%s/share/ecf"%ECFPROJ_LIB)
suite.add_variable("CARRA_PAR_FC_ACC",CARRA_PAR_FC_ACC)

SCHOST= 'hpc'
ECF_JOB_CMD = '%TROIKA% -c %TROIKA_CONFIG% submit -o %ECF_JOBOUT% %SCHOST% %ECF_JOB%'
ECF_KILL_CMD = '%TROIKA% -c %TROIKA_CONFIG% kill %SCHOST% %ECF_JOB%'
ECF_STATUS_CMD = '%TROIKA% -c %TROIKA_CONFIG% monitor %SCHOST% %ECF_JOB%'
suite.add_variable("SCHOST",            SCHOST)
suite.add_variable("ECF_JOB_CMD",       ECF_JOB_CMD)
suite.add_variable("ECF_KILL_CMD",      ECF_KILL_CMD)
suite.add_variable("ECF_STATUS_CMD",    ECF_STATUS_CMD)
suite.add_variable("QUEUE",             'nf')
suite.add_variable("SBU_CARRA_MEANS",             'c3srrp')
suite.add_variable("SUB_H",             "sbatch." + ECFPROJ_CONFIG + ".h")
suite.add_variable("TASK",           "")
suite.add_variable("CARRA_PERIOD",CARRA_PERIOD)
suite.add_variable("MEANS_SCR", MEANS_SCR)
suite.add_variable("MEANS_TOOLS_DIR", os.environ["MEANS_TOOLS_DIR"])
suite.add_variable("CARRA_MARS_EXPVER", os.getenv("CARRA_MARS_EXPVER") or "prod")
suite.add_variable("DBASE", os.getenv("DBASE") or "marser")
suite.add_variable("CARRA_SELECTED_LEVELS", os.environ.get("SELECTED_AN_LEVELS", "hl pl sfc ml"))
suite.add_variable("CARRA_SELECTED_FC_SFC", os.environ.get("CUSTOM_PARAMS_FC_SFC") or "__unset__")
for name in ("DAILY_MEANS_AN", "DAILY_MEANS_FC", "DAILY_SUMS", "DAILY_MINMAX",
             "MONTHLY_MEANS_AN", "MONTHLY_SUMS", "MONTHLY_MINMAX"):
    suite.add_variable(f"SELECTED_{name}", os.environ.get(f"SELECTED_{name}", "false"))
for name in ("AN_HL", "AN_ML", "AN_PL", "AN_SFC", "FC_ACC", "FC_SFC", "FC_SFC_MM", "FC_SFC_IN"):
    suite.add_variable(f"CARRA_PIPE_{name}", os.environ[f"CARRA_PAR_{name}"])

level_types = os.environ.get("SELECTED_AN_LEVELS", "hl pl sfc ml").split()

# Add common "par" limit to jobs
suite.add_limit("par", 10)
suite.add_limit("period_batches", int(os.environ.get("MAX_PERIOD_BATCHES", "1")))

SPLIT_SUM_VARS = CARRA_PAR_FC_ACC.split("/")
NBATCH = int(os.environ['NBATCH'])

# Only create batch variables if daily sums are selected
if SELECTED_DAILY_SUMS:
    NBATCH = min(NBATCH, len(SPLIT_SUM_VARS))
    split_size = len(SPLIT_SUM_VARS)//NBATCH
    rem_split = len(SPLIT_SUM_VARS) % NBATCH
    start_chunk = 0
    for i in range(0,NBATCH):
        end_chunk = start_chunk + split_size + (1 if i < rem_split else 0)
        chunks_sum = SPLIT_SUM_VARS[start_chunk:end_chunk]
        start_chunk = end_chunk
        print(f"Adding {chunks_sum} to CARRA_PAR_FC_ACC_batch{i+1}")
        suite.add_variable(f"CARRA_PAR_FC_ACC_batch{i+1}"," ".join(chunks_sum))

# ecflow does not like dashes, so renaming streams here
names_dict={"no-ar-cw":"west","no-ar-ce":"east","no-ar-pa":"pan_arctic"}

def create_selective_daily_monthly_means(stream:str):
    """
    Create only the selected processing tasks based on user selection
    """
    this_stream = names_dict[stream]
    run = ec.Family(f"{this_stream}")
    run.add_variable("ECFPROJ_STREAM", stream)

    # Track which tasks are created for dependency management
    created_daily_an_tasks = []
    created_daily_sum_tasks = []
    
    # Daily means for analysis files (if selected)
    if SELECTED_DAILY_MEANS_AN:
        for ltype in level_types:
            t1 = run.add_task(f"daily_mean_an_insta_{ltype}")
            created_daily_an_tasks.append(ltype)

    # Daily means for forecast files (if selected)
    if SELECTED_DAILY_MEANS_FC:
        t1 = run.add_task(f"daily_mean_fc_sfc")

    # Daily min/max for forecast files (if selected)
    if SELECTED_DAILY_MINMAX:
        t1 = run.add_task(f"daily_minmax_fc_sfc")

    # Daily sums (if selected)
    if SELECTED_DAILY_SUMS:
        for i in range(0,NBATCH):
            t1 = run.add_task(f"daily_sum_fc_sfc_batch{i+1}")
            created_daily_sum_tasks.append(i+1)

    # Monthly means of analysis (if selected and daily means AN were created)
    if SELECTED_MONTHLY_MEANS_AN:
        for ltype in level_types:
            t1 = run.add_task(f"monthly_means_an_insta_{ltype.upper()}")
            if ltype in created_daily_an_tasks:
                t1.add_trigger(f"daily_mean_an_insta_{ltype} == complete")

    # Monthly means of daily sums (if selected and daily sums were created)
    if SELECTED_MONTHLY_SUMS:
        t1 = run.add_task("monthly_means_of_daily_sums")
        # Only add trigger if we have the required daily sum tasks
        if len(created_daily_sum_tasks) > 0:
            mm = []
            for bat in created_daily_sum_tasks:
                mm.append(f"(daily_sum_fc_sfc_batch{bat} == complete)")
            if mm:
                long_rule="("+" and ".join(mm)+")"
                t1.add_trigger(long_rule)

    # Monthly min/max (if selected and daily minmax was created)
    if SELECTED_MONTHLY_MINMAX:
        t1 = run.add_task("monthly_minmax")
        if SELECTED_DAILY_MINMAX:
            t1.add_trigger(f"daily_minmax_fc_sfc == complete")

    # Archive task (only if we have something to archive)
    archive_conditions = []
    if SELECTED_MONTHLY_SUMS:
        archive_conditions.append("(monthly_means_of_daily_sums == complete)")
    if SELECTED_MONTHLY_MINMAX:
        archive_conditions.append("(monthly_minmax == complete)")
    if SELECTED_MONTHLY_MEANS_AN:
        archive_conditions.extend(f"(monthly_means_an_insta_{ltype.upper()} == complete)" for ltype in level_types)
    if archive_conditions:
        archive_conditions.extend(f"(daily_mean_an_insta_{ltype} == complete)" for ltype in created_daily_an_tasks)
        archive_conditions.extend(f"(daily_sum_fc_sfc_batch{bat} == complete)" for bat in created_daily_sum_tasks)
        if SELECTED_DAILY_MINMAX:
            archive_conditions.append("(daily_minmax_fc_sfc == complete)")
        if SELECTED_DAILY_MEANS_FC:
            archive_conditions.append("(daily_mean_fc_sfc == complete)")
    
    if archive_conditions:
        t1 = run.add_task("archive_selected")
        if len(archive_conditions) > 1:
            long_rule = "(" + " and ".join(archive_conditions) + ")"
        else:
            long_rule = archive_conditions[0]
        t1.add_trigger(long_rule)

        # Clean scratch (only if archive task exists)
        #t1 = run.add_task(f"clean_scratch")
        #t1.add_trigger("(archive_to_marsscratch == complete)")

    return run

# Create one family per month, with a shared limit on active months.
period = datetime.strptime(CARRA_PERIOD, "%Y%m")
period_end = datetime.strptime(os.environ.get("SELECTED_PERIOD_END", CARRA_PERIOD), "%Y%m")
if period_end < period:
    raise ValueError("SELECTED_PERIOD_END must not precede CARRA_PERIOD")
while True:
    period_name = f"{period.year:04d}{period.month:02d}"
    fs = suite.add_family(period_name)
    fs.add_variable("CARRA_PERIOD", period_name)
    fs.add_inlimit(ec.InLimit("period_batches", "", 1, True, False))
    for ecfproj_stream in ecfproj_streams:
        print(f"Creating selective family for {ecfproj_stream} in {period_name}")
        fs.add_family(create_selective_daily_monthly_means(ecfproj_stream))
    if period == period_end:
        break
    if period.month == 12:
        period = period.replace(year=period.year + 1, month=1)
    else:
        period = period.replace(month=period.month + 1)

if __name__=="__main__":
    # Define a client object with the target ecFlow server
    client = ec.Client(ECF_HOST, ECF_PORT)
    
    # Save the definition to a .def file
    print("Saving definition to file '%s.def'"%EXP)
    defs.save_as_defs("%s.def"%EXP)
    
    # If the force flag is set, load the suite regardless of whether an
    # experiment of the same name exists in the ecFlow server
    if FORCE == "True":
        client.load(defs, force=True)
    else:
        try:
            client.load(defs, force=False)
        except:
            print("ERROR: Could not load %s on %s@%s" %(suite.name(), ECF_HOST, ECF_PORT))
            print("Use the force option to replace an existing suite:")
            print("    ./ecfproj_start -f")
            exit(1)
    
    print("loading on %s@%s" %(ECF_HOST,ECF_PORT))
    
    # Suspend the suite to allow cycles to be forced complete
    client.suspend("/%s" %suite.name())
    # Begin the suite
    client.begin_suite("/%s" % suite.name(), True)
    
    # Resume the suite
    client.resume("/%s" %suite.name())
    
    exit(0)
EOF
    
    echo "$temp_suite"
}

# Initialize variables
PERIOD=""
PERIOD_START=""
PERIOD_END=""
MAX_PERIOD_BATCHES=1
SUITE_NAME="$DEFAULT_SUITE_NAME"
NBATCH="$DEFAULT_NBATCH"
CONFIG="$DEFAULT_CONFIG"
HHMM=""
STREAMS=""
FORCE_FLAG=""
EXPVER_OVERRIDE=""
DBASE_OVERRIDE=""

# Processing type flags
DO_DAILY_SUMS=false
DO_MONTHLY_SUMS=false
DO_DAILY_MEANS_AN=false
DO_DAILY_MEANS_FC=false
DO_MONTHLY_MEANS_AN=false
DO_DAILY_MINMAX=false
DO_MONTHLY_MINMAX=false

# Custom parameter variables
CUSTOM_PARAMS_SFC=""
CUSTOM_PARAMS_ML=""
CUSTOM_PARAMS_PL=""
CUSTOM_PARAMS_HL=""
CUSTOM_PARAMS_ACC=""
CUSTOM_PARAMS_FC_SFC=""

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case "$1" in
        -p|--period|--period-start|--period-end|--max-period-batches|-n|--suite-name|-b|--nbatch|-c|--config|-t|--time|-s|--streams|--expver|--dbase|--params-sfc|--params-ml|--params-pl|--params-hl|--params-acc|--params-fc-sfc)
            if [ $# -lt 2 ] || [ -z "$2" ] || [[ "$2" == -* ]]; then
                echo "Error: $1 requires a value" >&2
                exit 1
            fi
            ;;
    esac
    case $1 in
        -p|--period)
            PERIOD="$2"
            validate_period "$PERIOD"
            shift 2
            ;;
        --period-start)
            PERIOD_START="$2"
            validate_period "$PERIOD_START"
            shift 2
            ;;
        --period-end)
            PERIOD_END="$2"
            validate_period "$PERIOD_END"
            shift 2
            ;;
        --max-period-batches)
            MAX_PERIOD_BATCHES="$2"
            shift 2
            ;;
        -n|--suite-name)
            SUITE_NAME="$2"
            shift 2
            ;;
        -b|--nbatch)
            NBATCH="$2"
            shift 2
            ;;
        -c|--config)
            CONFIG="$2"
            shift 2
            ;;
        -t|--time)
            HHMM="$2"
            shift 2
            ;;
        -s|--streams)
            STREAMS="$2"
            shift 2
            ;;
        --force)
            FORCE_FLAG="-f"
            shift
            ;;
        --expver)
            if [ $# -lt 2 ] || [ -z "$2" ] || [[ "$2" == --* ]]; then
                echo "Error: --expver requires a value" >&2
                exit 1
            fi
            EXPVER_OVERRIDE="$2"
            shift 2
            ;;
        --dbase)
            DBASE_OVERRIDE="$2"
            shift 2
            ;;
        --daily-sums)
            DO_DAILY_SUMS=true
            shift
            ;;
        --monthly-sums)
            DO_MONTHLY_SUMS=true
            shift
            ;;
        --daily-means-an)
            DO_DAILY_MEANS_AN=true
            shift
            ;;
        --daily-means-fc)
            DO_DAILY_MEANS_FC=true
            shift
            ;;
        --monthly-means-an)
            DO_MONTHLY_MEANS_AN=true
            shift
            ;;
        --daily-minmax)
            DO_DAILY_MINMAX=true
            shift
            ;;
        --monthly-minmax)
            DO_MONTHLY_MINMAX=true
            shift
            ;;
        --params-sfc)
            CUSTOM_PARAMS_SFC=$(normalize_params "$2")
            shift 2
            ;;
        --params-ml)
            CUSTOM_PARAMS_ML=$(normalize_params "$2")
            shift 2
            ;;
        --params-pl)
            CUSTOM_PARAMS_PL=$(normalize_params "$2")
            shift 2
            ;;
        --params-hl)
            CUSTOM_PARAMS_HL=$(normalize_params "$2")
            shift 2
            ;;
        --params-acc)
            CUSTOM_PARAMS_ACC=$(normalize_params "$2")
            shift 2
            ;;
        --params-fc-sfc)
            CUSTOM_PARAMS_FC_SFC=$(normalize_params "$2")
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            usage
            exit 1
            ;;
    esac
done

# Validate required arguments
if [ -n "$PERIOD" ] && { [ -n "$PERIOD_START" ] || [ -n "$PERIOD_END" ]; }; then
    echo "Error: --period cannot be combined with --period-start or --period-end" >&2
    exit 1
fi
if [ -z "$PERIOD" ]; then
    if [ -z "$PERIOD_START" ] || [ -z "$PERIOD_END" ]; then
        echo "Error: provide --period or both --period-start and --period-end" >&2
        exit 1
    fi
    if [[ "$PERIOD_START" > "$PERIOD_END" ]]; then
        echo "Error: --period-start must not be later than --period-end" >&2
        exit 1
    fi
    PERIOD="$PERIOD_START"
else
    PERIOD_END="$PERIOD"
fi
if ! [[ "$MAX_PERIOD_BATCHES" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: --max-period-batches must be a positive integer" >&2
    exit 1
fi
PERIOD_LABEL="$PERIOD"
if [ "$PERIOD_END" != "$PERIOD" ]; then
    PERIOD_LABEL="${PERIOD}_${PERIOD_END}"
fi
export SELECTED_PERIOD_END="$PERIOD_END" MAX_PERIOD_BATCHES

# Check if at least one processing type is selected
if [ "$DO_DAILY_SUMS" = false ] && [ "$DO_MONTHLY_SUMS" = false ] && \
   [ "$DO_DAILY_MEANS_AN" = false ] && [ "$DO_DAILY_MEANS_FC" = false ] && \
   [ "$DO_MONTHLY_MEANS_AN" = false ] && [ "$DO_DAILY_MINMAX" = false ] && \
   [ "$DO_MONTHLY_MINMAX" = false ]; then
    echo "Error: At least one processing type must be selected"
    echo "Use --daily-sums, --monthly-sums, --daily-means-an, etc."
    usage
    exit 1
fi

if ! [[ "$NBATCH" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: --nbatch must be a positive integer" >&2
    exit 1
fi

for params in "$CUSTOM_PARAMS_HL" "$CUSTOM_PARAMS_ML" "$CUSTOM_PARAMS_PL" \
              "$CUSTOM_PARAMS_SFC" "$CUSTOM_PARAMS_ACC" "$CUSTOM_PARAMS_FC_SFC"; do
    if [ -n "$params" ] && ! [[ "$params" =~ ^[0-9]+(/[0-9]+)*$ ]]; then
        echo "Error: parameters must be numeric codes separated by commas or slashes" >&2
        exit 1
    fi
done
if [ -n "$EXPVER_OVERRIDE" ] && ! [[ "$EXPVER_OVERRIDE" =~ ^[a-zA-Z0-9]+$ ]]; then
    echo "Error: --expver must be alphanumeric" >&2
    exit 1
fi
if [ -n "$DBASE_OVERRIDE" ] && ! [[ "$DBASE_OVERRIDE" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "Error: --dbase must contain only letters, digits, underscores or hyphens" >&2
    exit 1
fi
if [ -n "$HHMM" ]; then
    echo "Error: timed selective suites are not available in this checkout" >&2
    exit 1
fi

if [ -n "$CUSTOM_PARAMS_FC_SFC" ] && { [ "$DO_DAILY_MINMAX" = true ] || [ "$DO_MONTHLY_MINMAX" = true ]; }; then
    IFS='/' read -ra minmax_params <<< "$CUSTOM_PARAMS_FC_SFC"
    for param in "${minmax_params[@]}"; do
        case "$param" in
            201|202) ;;
            228029) if [ "$DO_MONTHLY_MINMAX" = true ]; then
                echo "Error: monthly min/max does not support parameter $param" >&2
                exit 1
            fi ;;
            *) echo "Error: min/max does not support parameter $param" >&2; exit 1 ;;
        esac
    done
fi

# Display configuration
echo "=== ECF Selected Suite Submission ==="
echo "Periods: $PERIOD to $PERIOD_END (maximum concurrent months: $MAX_PERIOD_BATCHES)"
echo "Suite Name: ${SUITE_NAME}_$PERIOD_LABEL"
echo "Number of Batches: $NBATCH"
echo "Configuration: $CONFIG"
if [ -n "$HHMM" ]; then
    echo "Scheduled Time: $HHMM"
fi
if [ -n "$STREAMS" ]; then
    echo "Streams: $STREAMS"
fi

echo ""
echo "Selected Processing Types:"
[ "$DO_DAILY_SUMS" = true ] && echo "  - Daily sums of accumulated variables"
[ "$DO_MONTHLY_SUMS" = true ] && echo "  - Monthly means of daily sums"
[ "$DO_DAILY_MEANS_AN" = true ] && echo "  - Daily means of analysis instantaneous"
[ "$DO_DAILY_MEANS_FC" = true ] && echo "  - Daily means of forecast variables"
[ "$DO_MONTHLY_MEANS_AN" = true ] && echo "  - Monthly means of analysis variables"
[ "$DO_DAILY_MINMAX" = true ] && echo "  - Daily min/max of forecast variables"
[ "$DO_MONTHLY_MINMAX" = true ] && echo "  - Monthly min/max variables"

echo ""
echo "Custom Parameters:"
[ -n "$CUSTOM_PARAMS_SFC" ] && echo "  - Surface: $CUSTOM_PARAMS_SFC"
[ -n "$CUSTOM_PARAMS_ML" ] && echo "  - Model Level: $CUSTOM_PARAMS_ML"
[ -n "$CUSTOM_PARAMS_PL" ] && echo "  - Pressure Level: $CUSTOM_PARAMS_PL"
[ -n "$CUSTOM_PARAMS_HL" ] && echo "  - Height Level: $CUSTOM_PARAMS_HL"
[ -n "$CUSTOM_PARAMS_ACC" ] && echo "  - Accumulated: $CUSTOM_PARAMS_ACC"
[ -n "$CUSTOM_PARAMS_FC_SFC" ] && echo "  - Forecast Surface: $CUSTOM_PARAMS_FC_SFC"

# Pass overrides through config reloads and store the resulting values in ecFlow.
SELECTED_AN_LEVELS=""
for level in hl pl sfc ml; do
    case "$level" in
        hl) value="$CUSTOM_PARAMS_HL" ;;
        pl) value="$CUSTOM_PARAMS_PL" ;;
        sfc) value="$CUSTOM_PARAMS_SFC" ;;
        ml) value="$CUSTOM_PARAMS_ML" ;;
    esac
    [ -z "$value" ] || SELECTED_AN_LEVELS="$SELECTED_AN_LEVELS $level"
done
export SELECTED_AN_LEVELS="${SELECTED_AN_LEVELS:-hl pl sfc ml}"
[ -z "$CUSTOM_PARAMS_HL" ] || export CARRA_PIPE_AN_HL="$CUSTOM_PARAMS_HL"
[ -z "$CUSTOM_PARAMS_ML" ] || export CARRA_PIPE_AN_ML="$CUSTOM_PARAMS_ML"
[ -z "$CUSTOM_PARAMS_PL" ] || export CARRA_PIPE_AN_PL="$CUSTOM_PARAMS_PL"
[ -z "$CUSTOM_PARAMS_SFC" ] || export CARRA_PIPE_AN_SFC="$CUSTOM_PARAMS_SFC"
[ -z "$CUSTOM_PARAMS_ACC" ] || export CARRA_PIPE_FC_ACC="$CUSTOM_PARAMS_ACC"
[ -z "$CUSTOM_PARAMS_FC_SFC" ] || export CARRA_PIPE_FC_SFC="$CUSTOM_PARAMS_FC_SFC"
[ -z "$CUSTOM_PARAMS_FC_SFC" ] || export CARRA_PIPE_FC_SFC_MM="$CUSTOM_PARAMS_FC_SFC"
[ -z "$CUSTOM_PARAMS_FC_SFC" ] || export CARRA_PIPE_FC_SFC_IN="$CUSTOM_PARAMS_FC_SFC"
export CUSTOM_PARAMS_FC_SFC
if [ -n "$EXPVER_OVERRIDE" ]; then
    export CARRA_MARS_EXPVER="$EXPVER_OVERRIDE"
fi
if [ -n "$DBASE_OVERRIDE" ]; then
    export DBASE="$DBASE_OVERRIDE"
    export CARRA_PIPE_DBASE="$DBASE_OVERRIDE"
fi

# Export the suite name and other variables needed by ecfproj_start
export NAME_OF_SUITE="$SUITE_NAME"
export NBATCH

# Export selected processing types for the custom suite script
export SELECTED_DAILY_SUMS="$DO_DAILY_SUMS"
export SELECTED_MONTHLY_SUMS="$DO_MONTHLY_SUMS"
export SELECTED_DAILY_MEANS_AN="$DO_DAILY_MEANS_AN"
export SELECTED_DAILY_MEANS_FC="$DO_DAILY_MEANS_FC"
export SELECTED_MONTHLY_MEANS_AN="$DO_MONTHLY_MEANS_AN"
export SELECTED_DAILY_MINMAX="$DO_DAILY_MINMAX"
export SELECTED_MONTHLY_MINMAX="$DO_MONTHLY_MINMAX"

echo ""
echo "Creating custom suite generation script..."

# Create custom suite script
TEMP_SUITE=$(create_custom_suite_script) || exit 1
echo "Created temporary suite script: $TEMP_SUITE"
export ECFPROJ_SUITE_SCRIPT="$TEMP_SUITE"

echo ""
echo "Creating batch ECF scripts if needed..."

# Create new batch ecf scripts if not there (only if daily sums are selected)
if [ "$DO_DAILY_SUMS" = true ]; then
    for i in $(seq 1 $NBATCH); do
        if [ ! -f ../share/ecf/daily_sum_fc_sfc_batch${i}.ecf ]; then
            MSCR=../share/ecf/daily_sum_fc_sfc_batch${i}.ecf
            echo "Creating missing ecf script $MSCR"
            sed "s/REPLACEBATCHNUMBER/$i/g" ../share/ecf/daily_sum_fc_sfc_batch_template.ecf > $MSCR
        fi
    done
fi

# Set streams if provided
if [ -n "$STREAMS" ]; then
    export ECFPROJ_STREAMS="$STREAMS"
fi

echo ""
echo "Starting ECF suite submission..."

# Determine execution mode and run ecfproj_start
if [ -z "$HHMM" ]; then
    echo "Running standard suite"
    echo "Suite name will be: ${NAME_OF_SUITE}_$PERIOD_LABEL"
    ./ecfproj_start $FORCE_FLAG -s "$PERIOD" -c "$CONFIG" -e "${NAME_OF_SUITE}_$PERIOD_LABEL"
    ECFPROJ_EXIT_CODE=$?
else
    echo "Running timed suite with HHMM=$HHMM"
    echo "Suite name will be: ${NAME_OF_SUITE}_$PERIOD_LABEL"
    export USE_TIMED=1
    export HHMM=$HHMM
    ./ecfproj_start $FORCE_FLAG -s "$PERIOD" -c "$CONFIG" -e "${NAME_OF_SUITE}_$PERIOD_LABEL"
    ECFPROJ_EXIT_CODE=$?
fi

# Clean up temporary files
rm -f "$TEMP_SUITE"

echo ""
if [ $ECFPROJ_EXIT_CODE -eq 0 ]; then
    echo "=== Submission Complete ==="
    echo "Suite: ${NAME_OF_SUITE}_$PERIOD_LABEL"
    echo "Only selected processing types were included in the suite"
    echo "Check ECF server for job status"
else
    echo "=== Submission Failed ==="
    echo "ecfproj_start returned exit code: $ECFPROJ_EXIT_CODE"
fi

exit $ECFPROJ_EXIT_CODE
