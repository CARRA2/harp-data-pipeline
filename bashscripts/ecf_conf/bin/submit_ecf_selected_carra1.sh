#!/usr/bin/env bash

# submit_ecf_selected_carra1.sh - Selective ECF Suite Submission Script for CARRA1
# 
# This script allows you to submit only selected types of climate means
# for specific parameters, periods, and domains, providing more control than the
# full suite submission.
#
# Author: Based on submit_ecf_selected.sh
# Usage: ./submit_ecf_selected_carra1.sh [OPTIONS]

# Set default values
DEFAULT_SUITE_NAME="carra2_selected"
DEFAULT_NBATCH=4
DEFAULT_CONFIG="means"
DEFAULT_DOMAINS="no-ar-ce,no-ar-cw"

# Function to display usage information
usage() {
    cat << EOF
Usage: $0 [OPTIONS]

DESCRIPTION:
    Submit selected ECF climate means processing tasks with customizable parameters.
    This script provides fine-grained control over which climate means to process,
    allowing you to select specific parameter types, domains, and customize processing options.

REQUIRED OPTIONS:
    -p, --period YYYYMM         Period to process (format: YYYYMM, e.g., 202301)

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
    -d, --domains DOMAINS      Comma-separated list of domains to process (default: $DEFAULT_DOMAINS)
                               Available: no-ar-ce, no-ar-cw, no-ar-pa
    -b, --nbatch NUMBER        Number of batches for parallel processing (default: $DEFAULT_NBATCH)
                               If set to match the number of parameters, each parameter gets its own batch
    -c, --config CONFIG        System configuration (default: $DEFAULT_CONFIG)

    -c, --config CONFIG        System configuration (default: $DEFAULT_CONFIG)
    -t, --time HHMM            Schedule suite to run at specific time (format: HHMM)
    --force                    Force replace existing suite
    --def-only                 Only create the .def file without submitting to ecFlow

EXAMPLES:
    # Process daily sums and monthly means for default parameters on both domains
    $0 -p 202301 --daily-sums --monthly-sums

    # Process only daily sums with custom accumulated parameters for east domain
    $0 -p 202301 --daily-sums --params-acc "47,146,169,175" -d no-ar-ce

    # Process daily means for surface with custom parameters and 6 batches
    $0 -p 202301 --daily-means-an --params-sfc "31,34,78,79" -b 6

    # Schedule processing at 23:50 with custom suite name
    $0 -p 202301 --daily-sums --monthly-sums -t 2350 -n "my_custom_suite"

    # Process only daily sums with custom accumulated parameters for east domain
    $0 -p 202301 --daily-sums --params-acc "47,146,169,175" -d no-ar-ce

    # Process with each parameter in its own batch (19 parameters = 19 batches)
    $0 -p 202308 --daily-sums --monthly-sums --params-acc "169,175,176,177,178,179,210,211,228228,235015,235017,235018,235019,235071,235072,260259,260264,260430,2" -b 19

    # Process daily means for surface with custom parameters and 6 batches


NOTES:
    - Parameters can be specified as comma-separated (31,34,78) or slash-separated (31/34/78)
    - If no custom parameters are specified, defaults from env.sh will be used
    - The script will create necessary batch ECF files automatically
    - Use --force to replace an existing suite with the same name
    - Use --def-only to only generate the .def file without submitting to ecFlow server

EOF
}

# Function to convert comma-separated to slash-separated parameters
normalize_params() {
    echo "$1" | sed 's/,/\//g'
}

# Function to validate period format
validate_period() {
    if [[ ! "$1" =~ ^[0-9]{6}$ ]]; then
        echo "Error: Period must be in YYYYMM format (e.g., 202301)"
        exit 1
    fi
}

# Function to create custom env variables
create_custom_env() {
    local temp_env=$(mktemp)
    
    # Source original env.sh
    if [ -f ./env.sh ]; then
        cp ./env.sh "$temp_env"
    else
        echo "Error: env.sh not found in current directory"
        exit 1
    fi
    
    # Override with custom parameters if provided
    if [ -n "$CUSTOM_PARAMS_SFC" ]; then
        echo "export CARRA_PAR_AN_SFC=\"$CUSTOM_PARAMS_SFC\"" >> "$temp_env"
        echo "export CARRA_PAR_AN_SFC_ARXIV=\"$CUSTOM_PARAMS_SFC\"" >> "$temp_env"
    fi
    
    if [ -n "$CUSTOM_PARAMS_ML" ]; then
        echo "export CARRA_PAR_AN_ML=\"$CUSTOM_PARAMS_ML\"" >> "$temp_env"
    fi
    
    if [ -n "$CUSTOM_PARAMS_PL" ]; then
        echo "export CARRA_PAR_AN_PL=\"$CUSTOM_PARAMS_PL\"" >> "$temp_env"
    fi
    
    if [ -n "$CUSTOM_PARAMS_HL" ]; then
        echo "export CARRA_PAR_AN_HL=\"$CUSTOM_PARAMS_HL\"" >> "$temp_env"
    fi
    
    if [ -n "$CUSTOM_PARAMS_ACC" ]; then
        echo "export CARRA_PAR_FC_ACC=\"$CUSTOM_PARAMS_ACC\"" >> "$temp_env"
    fi
    
    if [ -n "$CUSTOM_PARAMS_FC_SFC" ]; then
        echo "export CARRA_PAR_FC_SFC=\"$CUSTOM_PARAMS_FC_SFC\"" >> "$temp_env"
        echo "export CARRA_PAR_FC_SFC_MM=\"$CUSTOM_PARAMS_FC_SFC\"" >> "$temp_env"
    fi
    
    # Override NBATCH if specified
    if [ -n "$NBATCH" ]; then
        echo "export NBATCH=$NBATCH" >> "$temp_env"
    fi
    
    echo "$temp_env"
}

# Function to create a custom create_suite.py that only includes selected tasks
create_custom_suite_script() {
    local temp_suite=$(mktemp --suffix=.py)
    local original_suite="./create_suite.py"
    
    if [ ! -f "$original_suite" ]; then
        echo "Error: create_suite.py not found"
        exit 1
    fi
    
    # Read the original file and create a modified version
    cat > "$temp_suite" << 'EOF'
import os, sys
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
ARCHIVE_SCR = os.environ["ARCHIVE_SCR"]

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

# Check if only creating .def file
DEF_ONLY = os.getenv('DEF_ONLY', 'false').lower() == 'true'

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
suite.add_variable("ARCHIVE_SCR", ARCHIVE_SCR)

# Add common "par" limit to jobs
suite.add_limit("par", 10)


SPLIT_SUM_VARS = CARRA_PAR_FC_ACC.split("/")
NBATCH = int(os.environ['NBATCH'])

# Only create batch variables if daily sums are selected
if SELECTED_DAILY_SUMS:
    num_params = len(SPLIT_SUM_VARS)
    
    # Warn if NBATCH is greater than number of parameters
    if NBATCH > num_params:
        print(f"WARNING: Number of batches ({NBATCH}) is greater than number of parameters ({num_params})")
        print(f"         Adjusting to {num_params} batches to avoid empty batches")
        NBATCH = num_params
    
    split_size = num_params // NBATCH
    rem_split = num_params % NBATCH
    start_chunk = 0
    batch_count = 0
    
    for i in range(0, NBATCH):
        end_chunk = start_chunk + split_size + (1 if i < rem_split else 0)
        chunks_sum = SPLIT_SUM_VARS[start_chunk:end_chunk]
        
        # Only create batch if it has parameters
        if len(chunks_sum) > 0:
            batch_count += 1
            print(f"Adding {chunks_sum} to CARRA_PAR_FC_ACC_batch{batch_count}")
            suite.add_variable(f"CARRA_PAR_FC_ACC_batch{batch_count}", " ".join(chunks_sum))
        
        start_chunk = end_chunk
    
    # Update NBATCH to actual number of batches created
    NBATCH = batch_count
    print(f"Created {NBATCH} batches for {num_params} parameters")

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
        for ltype in ["hl","pl","sfc","ml"]:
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
        for i in range(1, NBATCH + 1):
            t1 = run.add_task(f"daily_sum_fc_sfc_batch{i}")
            created_daily_sum_tasks.append(i)

    # Monthly means of analysis (if selected and daily means AN were created)
    if SELECTED_MONTHLY_MEANS_AN and created_daily_an_tasks:
        t1 = run.add_task(f"monthly_means_an_insta")
        # Only add trigger if we have the required daily tasks
        if len(created_daily_an_tasks) > 0:
            mm = []
            for ltype in created_daily_an_tasks:
                mm.append(f"(daily_mean_an_insta_{ltype} == complete)")
            if len(mm) > 1:
                long_rule = "(" + " and ".join(mm) + ")"
            else:
                long_rule = mm[0]
            t1.add_trigger(long_rule)

    # Monthly means of daily sums (if selected and daily sums were created)
    if SELECTED_MONTHLY_SUMS and created_daily_sum_tasks:
        t1 = run.add_task("monthly_mean_fc_accum")
        # Only add trigger if we have the required daily sum tasks
        if len(created_daily_sum_tasks) > 0:
            mm = []
            for bat in created_daily_sum_tasks:
                mm.append(f"(daily_sum_fc_sfc_batch{bat} == complete)")
            long_rule = "(" + " and ".join(mm) + ")"
            t1.add_trigger(long_rule)


    # Monthly min/max (if selected and daily minmax was created)
    if SELECTED_MONTHLY_MINMAX and SELECTED_DAILY_MINMAX:
        t1 = run.add_task("monthly_minmax")
        t1.add_trigger(f"daily_minmax_fc_sfc == complete")
    # Archive task (only if we have something to archive)
    archive_conditions = []
    if SELECTED_MONTHLY_SUMS and created_daily_sum_tasks:
        archive_conditions.append("(monthly_mean_fc_accum == complete)")
    if SELECTED_MONTHLY_MINMAX and SELECTED_DAILY_MINMAX:
        archive_conditions.append("(monthly_minmax == complete)")
    if SELECTED_MONTHLY_MEANS_AN and created_daily_an_tasks:
        archive_conditions.append("(monthly_means_an_insta == complete)")
    
    if archive_conditions:
        # Add change_headers task before archiving
        t1 = run.add_task(f"change_headers")
        if len(archive_conditions) > 1:
            long_rule = "(" + " and ".join(archive_conditions) + ")"
        else:
            long_rule = archive_conditions[0]
        t1.add_trigger(long_rule)
        
        # Archive task depends on change_headers
        t1 = run.add_task(f"archive_to_mars")
        t1.add_trigger("(change_headers == complete)")

        # Clean scratch (only if archive task exists)
        t1 = run.add_task(f"clean_scratch")
        t1.add_trigger("(archive_to_mars == complete)")


    return run


# Create the families in the suite
fs = suite.add_family(CARRA_PERIOD)
for ecfproj_stream in ecfproj_streams:
    print(f"Creating selective family for {ecfproj_stream}")
    fs.add_family(create_selective_daily_monthly_means(ecfproj_stream))

if __name__=="__main__":
    # Save the definition to a .def file
    print("Saving definition to file '%s.def'"%EXP)
    defs.save_as_defs("%s.def"%EXP)
    
    # If DEF_ONLY is set, skip submission
    if DEF_ONLY:
        print("DEF_ONLY mode: .def file created, skipping submission to ecFlow server")
        exit(0)
    
    # Define a client object with the target ecFlow server
    client = ec.Client(ECF_HOST, ECF_PORT)
    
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
SUITE_NAME="$DEFAULT_SUITE_NAME"
NBATCH="$DEFAULT_NBATCH"
CONFIG="$DEFAULT_CONFIG"
DOMAINS="$DEFAULT_DOMAINS"
HHMM=""
FORCE_FLAG=""
DEF_ONLY=false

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
    case $1 in
        -p|--period)
            PERIOD="$2"
            validate_period "$PERIOD"
            shift 2
            ;;
        -n|--suite-name)
            SUITE_NAME="$2"
            shift 2
            ;;
        -d|--domains)
            DOMAINS="$2"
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
        --force)
            FORCE_FLAG="-f"
            shift
            ;;
        --def-only)
            DEF_ONLY=true
            shift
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
if [ -z "$PERIOD" ]; then
    echo "Error: Period is required (-p YYYYMM)"
    usage
    exit 1
fi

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

# Display configuration
echo "=== ECF Selected Suite Submission (CARRA1) ==="
echo "Period: $PERIOD"
echo "Suite Name: ${SUITE_NAME}_$PERIOD"
echo "Domains: $DOMAINS"
echo "Number of Batches: $NBATCH"
echo "Configuration: $CONFIG"
if [ -n "$HHMM" ]; then
    echo "Scheduled Time: $HHMM"
fi
if [ "$DEF_ONLY" = true ]; then
    echo "Mode: DEF file creation only (no submission)"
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
# Create temporary environment file with custom parameters
TEMP_ENV=$(create_custom_env)
echo "Created temporary environment file: $TEMP_ENV"

# Source the temporary environment
source "$TEMP_ENV"

# Validate batch count vs parameter count for daily sums
if [ "$DO_DAILY_SUMS" = true ] && [ -n "$CUSTOM_PARAMS_ACC" ]; then
    # Count the number of parameters
    PARAM_COUNT=$(echo "$CUSTOM_PARAMS_ACC" | tr '/' '\n' | wc -l)
    if [ "$NBATCH" -gt "$PARAM_COUNT" ]; then
        echo ""
        echo "WARNING: Number of batches ($NBATCH) exceeds number of parameters ($PARAM_COUNT)"
        echo "         Will adjust to $PARAM_COUNT batches to avoid empty batches"
        NBATCH=$PARAM_COUNT
    fi
fi

TEMP_ENV=$(create_custom_env)
echo "Created temporary environment file: $TEMP_ENV"

# Source the temporary environment
source "$TEMP_ENV"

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

# Export DEF_ONLY flag
export DEF_ONLY="$DEF_ONLY"

echo ""
echo "Creating custom suite generation script..."

# Create custom suite script
TEMP_SUITE=$(create_custom_suite_script)
echo "Created temporary suite script: $TEMP_SUITE"

# Backup original create_suite.py and replace with custom version
if [ -f "./create_suite.py" ]; then
    cp "./create_suite.py" "./create_suite.py.backup.$$"
    echo "Backed up original create_suite.py to create_suite.py.backup.$$"
fi

cp "$TEMP_SUITE" "./create_suite.py"
echo "Replaced create_suite.py with selective version"

echo ""
echo "Creating batch ECF scripts if needed..."

# Create new batch ecf scripts if not there (only if daily sums are selected)
if [ "$DO_DAILY_SUMS" = true ]; then
    # Check if template exists
    if [ ! -f ../share/ecf/daily_sum_fc_sfc_batch_template.ecf ]; then
        echo "ERROR: Template file ../share/ecf/daily_sum_fc_sfc_batch_template.ecf not found"
        echo "       This file is required to create batch ECF scripts"
        exit 1
    fi
    
    for i in $(seq 1 $NBATCH); do
        if [ ! -f ../share/ecf/daily_sum_fc_sfc_batch${i}.ecf ]; then
            MSCR=../share/ecf/daily_sum_fc_sfc_batch${i}.ecf
            echo "Creating missing ecf script $MSCR"
            sed "s/REPLACEBATCHNUMBER/$i/g" ../share/ecf/daily_sum_fc_sfc_batch_template.ecf > $MSCR
        else
            echo "ECF script already exists: ../share/ecf/daily_sum_fc_sfc_batch${i}.ecf"
        fi
    done
fi


# Set domains (streams)
export ECFPROJ_STREAMS="$DOMAINS"

echo ""
if [ "$DEF_ONLY" = true ]; then
    echo "Creating .def file only (no submission)..."
else
    echo "Starting ECF suite submission..."
fi

# Determine execution mode and run ecfproj_start
if [ -z "$HHMM" ]; then
    echo "Running standard suite"
    echo "Suite name will be: ${NAME_OF_SUITE}_$PERIOD"
    if [ "$DEF_ONLY" = true ]; then
        ./ecfproj_start $FORCE_FLAG -s $PERIOD -c $CONFIG -e ${NAME_OF_SUITE}_$PERIOD
    else
        ./ecfproj_start $FORCE_FLAG -s $PERIOD -c $CONFIG -e ${NAME_OF_SUITE}_$PERIOD
    fi
    ECFPROJ_EXIT_CODE=$?
else
    echo "Running timed suite with HHMM=$HHMM"
    echo "Suite name will be: ${NAME_OF_SUITE}_$PERIOD"
    export USE_TIMED=1
    export HHMM=$HHMM
    ./ecfproj_start $FORCE_FLAG -s $PERIOD -c $CONFIG -e ${NAME_OF_SUITE}_$PERIOD
    ECFPROJ_EXIT_CODE=$?
fi

# Restore original create_suite.py
if [ -f "./create_suite.py.backup.$$" ]; then
    mv "./create_suite.py.backup.$$" "./create_suite.py"
    echo "Restored original create_suite.py"
fi

# Clean up temporary files
rm -f "$TEMP_ENV"
rm -f "$TEMP_SUITE"

echo ""
if [ $ECFPROJ_EXIT_CODE -eq 0 ]; then
    if [ "$DEF_ONLY" = true ]; then
        echo "=== .def File Creation Complete ==="
        echo "Suite: ${NAME_OF_SUITE}_$PERIOD"
        echo "Definition file: ${NAME_OF_SUITE}_$PERIOD.def"
        echo "Only selected processing types were included in the definition"
    else
        echo "=== Submission Complete ==="
        echo "Suite: ${NAME_OF_SUITE}_$PERIOD"
        echo "Domains: $DOMAINS"
        echo "Only selected processing types were included in the suite"
        echo "Check ECF server for job status"
    fi
else
    echo "=== Operation Failed ==="
    echo "ecfproj_start returned exit code: $ECFPROJ_EXIT_CODE"
fi

exit $ECFPROJ_EXIT_CODE

PARAMETER SELECTION OPTIONS:
    --params-sfc PARAMS        Custom surface parameters (comma or slash separated)
    --params-ml PARAMS         Custom model level parameters (comma or slash separated)
    --params-pl PARAMS         Custom pressure level parameters (comma or slash separated)
    --params-hl PARAMS         Custom height level parameters (comma or slash separated)
    --params-acc PARAMS        Custom accumulated parameters (comma or slash separated)
    --params-fc-sfc PARAMS     Custom forecast surface parameters (comma or slash separated)
    -d, --domains DOMAINS      Comma-separated list of domains to process (default: $DEFAULT_DOMAINS)
                               Available: no-ar-ce, no-ar-cw, no-ar-pa
    -b, --nbatch NUMBER        Number of batches for parallel processing (default: $DEFAULT_NBATCH)
                               If set to match the number of parameters, each parameter gets its own batch
    -c, --config CONFIG        System configuration (default: $DEFAULT_CONFIG)
    -o, --output-path PATH     Custom output path (overrides MEANS_OUTPUT from env.sh)
                               Output will be stored in PATH/origin/YYYY/MM
                               Useful for running multiple batches with different parameters

    -c, --config CONFIG        System configuration (default: $DEFAULT_CONFIG)

    # Override NBATCH if specified
    if [ -n "$NBATCH" ]; then
        echo "export NBATCH=$NBATCH" >> "$temp_env"
    fi
    
    # Override MEANS_OUTPUT if specified
    if [ -n "$CUSTOM_OUTPUT_PATH" ]; then
        echo "export MEANS_OUTPUT=\"$CUSTOM_OUTPUT_PATH\"" >> "$temp_env"
    fi
    
    echo "$temp_env"

# Custom parameter variables
CUSTOM_PARAMS_SFC=""
CUSTOM_PARAMS_ML=""
CUSTOM_PARAMS_PL=""
CUSTOM_PARAMS_HL=""
CUSTOM_PARAMS_ACC=""
CUSTOM_PARAMS_FC_SFC=""
CUSTOM_OUTPUT_PATH=""

        --params-fc-sfc)
            CUSTOM_PARAMS_FC_SFC=$(normalize_params "$2")
            shift 2
            ;;
        -o|--output-path)
            CUSTOM_OUTPUT_PATH="$2"
            shift 2
            ;;
        -h|--help)

    # Process with each parameter in its own batch (19 parameters = 19 batches)
    $0 -p 202308 --daily-sums --monthly-sums --params-acc "169,175,176,177,178,179,210,211,228228,235015,235017,235018,235019,235071,235072,260259,260264,260430,2" -b 19

    # Process daily means for surface with custom parameters and 6 batches

    # Run multiple batches for same period with different parameters using custom output paths
    $0 -p 199107 --daily-sums --monthly-sums --params-acc "146,147,169" -o /path/to/output/batch1 -n "batch1_199107"
    $0 -p 199107 --daily-sums --monthly-sums --params-acc "174008,176,177" -o /path/to/output/batch2 -n "batch2_199107"

NOTES:

NOTES:
    - Parameters can be specified as comma-separated (31,34,78) or slash-separated (31/34/78)
    - If no custom parameters are specified, defaults from env.sh will be used
    - The script will create necessary batch ECF files automatically
    - Use --force to replace an existing suite with the same name
    - Use --def-only to only generate the .def file without submitting to ecFlow server
    - Use --output-path to specify a custom output directory for storing results
    - When running multiple batches for the same period with different parameters, use different
      output paths and suite names to avoid conflicts

    -d, --domains DOMAINS      Comma-separated list of domains to process (default: $DEFAULT_DOMAINS)
                               Available: no-ar-ce, no-ar-cw, no-ar-pa
    -b, --nbatch NUMBER        Number of batches for parallel processing (default: $DEFAULT_NBATCH)
                               If set to match the number of parameters, each parameter gets its own batch
    -c, --config CONFIG        System configuration (default: $DEFAULT_CONFIG)
    -o, --output-path PATH     Custom output path (overrides MEANS_OUTPUT from env.sh)
                               Output will be stored in PATH/origin/YYYY/MM
                               Useful for running multiple batches with different parameters
    -t, --time HHMM            Schedule suite to run at specific time (format: HHMM)
    --force                    Force replace existing suite
    --def-only                 Only create the .def file without submitting to ecFlow

    # Override NBATCH if specified
    if [ -n "$NBATCH" ]; then
        echo "export NBATCH=$NBATCH" >> "$temp_env"
    fi
    
    # Override MEANS_OUTPUT if specified
    if [ -n "$CUSTOM_OUTPUT_PATH" ]; then
        echo "export MEANS_OUTPUT=\"$CUSTOM_OUTPUT_PATH\"" >> "$temp_env"
    fi
    
    echo "$temp_env"
}

        --params-fc-sfc)
            CUSTOM_PARAMS_FC_SFC=$(normalize_params "$2")
            shift 2
            ;;
        -o|--output-path)
            CUSTOM_OUTPUT_PATH="$2"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;

# Display configuration
echo "=== ECF Selected Suite Submission (CARRA1) ==="
echo "Period: $PERIOD"
echo "Suite Name: ${SUITE_NAME}_$PERIOD"
echo "Domains: $DOMAINS"
echo "Number of Batches: $NBATCH"
echo "Configuration: $CONFIG"
if [ -n "$CUSTOM_OUTPUT_PATH" ]; then
    echo "Custom Output Path: $CUSTOM_OUTPUT_PATH"
fi
if [ -n "$HHMM" ]; then
    echo "Scheduled Time: $HHMM"
fi
if [ "$DEF_ONLY" = true ]; then
    echo "Mode: DEF file creation only (no submission)"
fi
