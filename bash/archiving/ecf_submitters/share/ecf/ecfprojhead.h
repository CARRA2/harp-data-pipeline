# Some generic varibales to load
TASK=%TASK%             export TASK
ECF_TRYNO=%ECF_TRYNO%   export ECF_TRYNO
CARRA_PERIOD=%CARRA_PERIOD%         export CARRA_PERIOD
ECFPROJ_LIB=%ECFPROJ_LIB%     export ECFPROJ_LIB
MEANS_SCR=%MEANS_SCR%     export MEANS_SCR
MEANS_TOOLS_DIR="%MEANS_TOOLS_DIR:__unset__%"
if [ "$MEANS_TOOLS_DIR" = "__unset__" ]; then unset MEANS_TOOLS_DIR; else export MEANS_TOOLS_DIR; fi
CARRA_SELECTED_FC_SFC="%CARRA_SELECTED_FC_SFC:__unset__%" export CARRA_SELECTED_FC_SFC
CARRA_PIPE_AN_HL="%CARRA_PIPE_AN_HL:__unset__%" export CARRA_PIPE_AN_HL
CARRA_PIPE_AN_ML="%CARRA_PIPE_AN_ML:__unset__%" export CARRA_PIPE_AN_ML
CARRA_PIPE_AN_PL="%CARRA_PIPE_AN_PL:__unset__%" export CARRA_PIPE_AN_PL
CARRA_PIPE_AN_SFC="%CARRA_PIPE_AN_SFC:__unset__%" export CARRA_PIPE_AN_SFC
CARRA_PIPE_AN_SOL="%CARRA_PIPE_AN_SOL:__unset__%" export CARRA_PIPE_AN_SOL
CARRA_PIPE_FC_ACC="%CARRA_PIPE_FC_ACC:__unset__%" export CARRA_PIPE_FC_ACC
CARRA_PIPE_FC_SFC="%CARRA_PIPE_FC_SFC:__unset__%" export CARRA_PIPE_FC_SFC
CARRA_PIPE_FC_SFC_MM="%CARRA_PIPE_FC_SFC_MM:__unset__%" export CARRA_PIPE_FC_SFC_MM
CARRA_PIPE_FC_SFC_IN="%CARRA_PIPE_FC_SFC_IN:__unset__%" export CARRA_PIPE_FC_SFC_IN

export ECF_PARENT ECF_GRANDPARENT
ECF_PARENT=$( perl -e "@_=split('/','$ECF_NAME');"'print $_[$#_-1]' )
ECF_GRANDPARENT=$( perl -e "@_=split('/','$ECF_NAME');"'print $_[$#_-2]' )

# Source config
. %ECFPROJ_LIB%/share/config/config.%ECFPROJ_CONFIG%

# Specific variables for this project
export CARRA_MARS_EXPVER="%CARRA_MARS_EXPVER:prod%"
export CARRA_PIPE_EXPVER="$CARRA_MARS_EXPVER"
export DBASE="%DBASE:marser%"
export CARRA_PIPE_DBASE="$DBASE"
