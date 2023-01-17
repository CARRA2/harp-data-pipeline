#!/bin/bash

YMD=$1
RUN=$2
FF=$3
MODEL=$4

YYYY=${YMD:0:4}
MM=${YMD:4:2}
DD=${YMD:6:2}

# Remove - for testing purposes
#export ECCODES_DEFINITION_PATH=/ec/res4/hpcperm/duuw/uwcw_verif/util/gl/definitions/:$ECCODES_DIR/share/eccodes/definitions
#ICM_ROOT="/ec/res4/scratch/duuw/hm_home"
#GRIB_DIR="/ec/res4/scratch/duuw/verification/ecflow/grib"
#ECFPROJ_LIB="/home/duuw/verification/create_ecflow_tasks/harp_sqlite"
#ECDEFPATH="/ec/res4/hpcperm/duuw/uwcw_verif/util/gl/definitions/"
#GRIB_VER_NLIST="nam_postprocess_DINI"
# Remove - for testing purposes

export ECCODES_DEFINITION_PATH=${ECDEFPATH}:$ECCODES_DIR/share/eccodes/definitions

ICM_SRC=${ICM_ROOT}/${MODEL}/archive/${YYYY}/${MM}/${DD}/${RUN}
GRIB_TRG=${GRIB_DIR}/${MODEL}/${YYYY}/${MM}/${DD}/${RUN}
BINDIR=${ECFPROJ_LIB}/bin
NAM_LIST=${ECFPROJ_LIB}/share/${GRIB_VER_NLIST}

[ -d ${GRIB_TRG} ] || mkdir -p ${GRIB_TRG}
cd ${GRIB_TRG}
grib_name=fc${YMD}${RUN}+0${FF}grib_ver

if [ -s ${ICM_SRC}/ICMSHHARM+00${FF} ]; then
  
  ln -s ${ICM_SRC}/ICMSHHARM+00${FF} ${GRIB_TRG}
  ${BINDIR}/gl -p -s ${GRIB_TRG}/ICMSHHARM+00${FF} -n ${NAM_LIST} -o ${GRIB_TRG}/${grib_name}
 
  if [ $? -eq 0 ]; then
    echo ""
    echo "The grib file ${GRIB_TRG}/${grib_name} was successfully created"
  else
    echo ""
    echo "ERROR: An issue occured with gl for the file ${GRIB_TRG}/${grib_name}"
    rm ${GRIB_TRG}/ICMSHHARM+00${FF}
    exit 1
  fi

  rm ${GRIB_TRG}/ICMSHHARM+00${FF}

else 
  echo "The file ${ICM_SRC}/ICMSHHARM+00${FF} does not exist, skipping"
  sleep 5
fi

exit 0

