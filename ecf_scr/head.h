#!%SHELL:/bin/ksh%

# New style for atos
# From: https://git.ecmwf.int/projects/USS/repos/ecflow_include/browse/head.h

# Defined a error handler
ERROR() {
   set -x
   set +e                      # Clear -e flag, so we don't fail
   # print error message
   errmsg="$2"
   if [ $1 -eq 0 ]; then
       errmsg="CANCELLED or TIMED OUT"
   fi
   ecflow_client --abort="$errmsg"
   trap - 0 $SIGNAL_LIST   # Remove the traps
   echo "The environment was:"
   printenv | sort
   # End the script
   if [ $1 -eq 0 ]; then
       exit -1
   else
       exit $1
   fi
}

# Trap any signal that may cause the script to fail
# Note: don't trap SIGTERM/SIGCONT for Slurm to properly reach shell children on cancel/timeout
export SIGNAL_LIST='1 2 3 4 5 6 7 8 10 11 13 24 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63 64'

for signal in $SIGNAL_LIST; do
  trap "ERROR $signal \"Signal $(kill -l $signal) ($signal) received \"" $signal
done

# Trap any calls to exit and errors caught by the -e flag
trap "ERROR \$? \"EXIT code \$?\"" 0

set -x # echo script lines as they are executed
set -e # stop the shell on first error
set -u # fail when using an undefined variable
set -o pipefail # If any command in a pipeline fails, that return code will be used as the return code of the whole pipeline

# Defines the variables that are needed for any communication with ECF
export ECF_PORT=%ECF_PORT%    # The server port number
export ECF_HOST=%ECF_HOST%    # The name of ecf host that issued this task
export ECF_NAME=%ECF_NAME%    # The name of this current task
export ECF_PASS=%ECF_PASS%    # A unique password
export ECF_TRYNO=%ECF_TRYNO%  # Current try number of the task
export ECF_RID=${SLURM_JOB_ID:-$$}
export TROIKA=/usr/local/bin/troika
module load ecflow #/%ECF_VERSION%
export SCHOST=hpc
# Tell ecFlow we have started
ecflow_client --init=$ECF_RID
## This part is to test the paths set in the Harmonie run
# The WRK variable in the run is set to the hm_home (I think)
# DTG is also set in the run
export WRK=/ec/res4/scratch/nhd/carra_tu_mock_data/hm_home
export PATH_DAY_MEANS=$WRK/carra_grib2 # output grib2 dir
export GITREPO=/home/nhd/scripts/carra/carra_means
export DTG=2022063000

PERIOD=%PERIOD%  export PERIOD



#export ECF_JOB=test
#export ECF_JOBOUT=$GITREPO/test.log

#export MODULEPATH=/usr/local/apps/modulefiles/lmod/prgenvs:/usr/local/apps/modulefiles/lmod/core:/usr/local/apps/modulefiles/lmod/compilers:/usr/local/apps/modulefiles/lmod/flavours/gnu/8.4
#export LMOD_PACKAGE_PATH=/usr/local/apps/modulefiles/share/
#export LMOD_CMD=/usr/local/apps/lmod/8.6.8/libexec/lmod

#This is not a good idea..
#module () {
#    eval $($LMOD_CMD bash "$@") && eval $(${LMOD_SETTARG_CMD:-:} -s sh)
#}
#
#module load conda
#conda activate py38
