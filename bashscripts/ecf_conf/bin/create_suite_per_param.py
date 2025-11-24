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
suite.add_variable("SUB_H",             "sbatch." + ECFPROJ_CONFIG + ".h")
suite.add_variable("TASK",           "")
suite.add_variable("CARRA_PERIOD",CARRA_PERIOD)
suite.add_variable("MEANS_SCR", MEANS_SCR)
suite.add_variable("ARCHIVE_SCR", ARCHIVE_SCR)

# Add common "par" limit to jobs
suite.add_limit("par", 10)

# Split parameters into individual list
SPLIT_SUM_VARS = CARRA_PAR_FC_ACC.split("/")
print(f"Processing {len(SPLIT_SUM_VARS)} parameters individually: {SPLIT_SUM_VARS}")

# ecflow does not like dashes, so renaming streams here
names_dict={"no-ar-cw":"west","no-ar-ce":"east"}

def create_per_param_daily_monthly_means(stream:str):
    """
    Create tasks for each parameter individually for both daily and monthly processing
    This ensures that if one parameter fails, others can still complete
    """
    this_stream = names_dict[stream]
    run = ec.Family(f"{this_stream}")
    run.add_variable("ECFPROJ_STREAM", stream)

    # Track which tasks are created for dependency management
    created_daily_an_tasks = []
    created_daily_sum_tasks = []
    
    # Daily means for analysis files (if selected)
    if SELECTED_DAILY_MEANS_AN:
        for ltype in ["hl","pl","sfc","sol","ml"]:
            t1 = run.add_task(f"daily_mean_an_{ltype}")
            created_daily_an_tasks.append(ltype)

    # Daily means for forecast files (if selected)
    if SELECTED_DAILY_MEANS_FC:
        t1 = run.add_task(f"daily_mean_fc_sfc")

    # Daily min/max for forecast files (if selected)
    if SELECTED_DAILY_MINMAX:
        t1 = run.add_task(f"daily_minmax_fc_sfc")

    # Daily sums - CREATE ONE TASK PER PARAMETER (if selected)
    if SELECTED_DAILY_SUMS:
        daily_sum_family = run.add_family("daily_sums")
        for param in SPLIT_SUM_VARS:
            t1 = daily_sum_family.add_task(f"daily_sum_param_{param}")
            t1.add_variable("CARRA_PARAM", param)
            created_daily_sum_tasks.append(param)

    # Monthly means of analysis (if selected and daily means AN were created)
    if SELECTED_MONTHLY_MEANS_AN and created_daily_an_tasks:
        for ltype in created_daily_an_tasks:
            t1 = run.add_task(f"monthly_mean_an_{ltype}")
            t1.add_trigger(f"daily_mean_an_{ltype} == complete")

    # Monthly means of forecast (if selected and daily means FC were created)
    if SELECTED_MONTHLY_MEANS_AN and SELECTED_DAILY_MEANS_FC:
        t1 = run.add_task("monthly_mean_fc_sfc")
        t1.add_trigger(f"daily_mean_fc_sfc == complete")

    # Monthly means of daily sums - CREATE ONE TASK PER PARAMETER (if selected and daily sums were created)
    if SELECTED_MONTHLY_SUMS and created_daily_sum_tasks:
        monthly_sum_family = run.add_family("monthly_sums")
        for param in created_daily_sum_tasks:
            t1 = monthly_sum_family.add_task(f"monthly_mean_param_{param}")
            t1.add_variable("CARRA_PARAM", param)
            # Trigger on the corresponding daily sum task
            t1.add_trigger(f"daily_sums/daily_sum_param_{param} == complete")

    # Monthly min/max (if selected and daily minmax was created)
    if SELECTED_MONTHLY_MINMAX and SELECTED_DAILY_MINMAX:
        t1 = run.add_task("monthly_minmax")
        t1.add_trigger(f"daily_minmax_fc_sfc == complete")

    # Make summary task (only if we have monthly tasks)
    summary_conditions = []
    if SELECTED_MONTHLY_MEANS_AN and created_daily_an_tasks:
        for ltype in created_daily_an_tasks:
            summary_conditions.append(f"(monthly_mean_an_{ltype} == complete)")
    if SELECTED_MONTHLY_MEANS_AN and SELECTED_DAILY_MEANS_FC:
        summary_conditions.append("(monthly_mean_fc_sfc == complete)")
    if SELECTED_MONTHLY_SUMS and created_daily_sum_tasks:
        # All monthly sum parameters must complete
        summary_conditions.append("(monthly_sums == complete)")
    if SELECTED_MONTHLY_MINMAX and SELECTED_DAILY_MINMAX:
        summary_conditions.append("(monthly_minmax == complete)")
    
    if summary_conditions:
        t1 = run.add_task(f"make_summary")
        if len(summary_conditions) > 1:
            long_rule = "(" + " and ".join(summary_conditions) + ")"
        else:
            long_rule = summary_conditions[0]
        t1.add_trigger(long_rule)

        # Change headers for each parameter separately
        if SELECTED_MONTHLY_SUMS and created_daily_sum_tasks:
            change_headers_family = run.add_family("change_headers")
            change_headers_family.add_trigger("(make_summary == complete)")
            for param in created_daily_sum_tasks:
                t1 = change_headers_family.add_task(f"change_headers_param_{param}")
                t1.add_variable("CARRA_PARAM", param)

            # Archive tasks - one per parameter
            archive_family = run.add_family("archive")
            archive_family.add_trigger("(change_headers == complete)")
            for param in created_daily_sum_tasks:
                t1 = archive_family.add_task(f"archive_param_{param}")
                t1.add_variable("CARRA_PARAM", param)
        else:
            # If no per-parameter processing, use standard archive
            t1 = run.add_task(f"change_headers")
            t1.add_trigger("(make_summary == complete)")

            t1 = run.add_task(f"archive_to_mars")
            t1.add_trigger("(change_headers == complete)")

    return run

# Create the families in the suite
fs = suite.add_family(CARRA_PERIOD)
for ecfproj_stream in ecfproj_streams:
    print(f"Creating per-parameter family for {ecfproj_stream}")
    fs.add_family(create_per_param_daily_monthly_means(ecfproj_stream))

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
