#!/bin/bash

YMD=$1
MODEL=$2

YYYY=${YMD:0:4}
MM=${YMD:4:2}
DD=${YMD:6:2}

# Remove - for testing purposes
#VFLD_DIR="/ec/res4/scratch/duuw/verification/ecflow/vfld"
#HARP_DIR="/home/duuw/R/harp-verif"
#ARCH_ROOT="/duuw/verification/FCTABLE"
#FCTABLE_DIR="/ec/res4/scratch/duuw/verification/ecflow/FCTABLE"
#CLEAN_FCTABLE="no"
#ARCHIVE_FCTABLE="no"
#DELAY_ARCHIVE_SQLITE=2
# Remove - for testing purposes
if [ "$#" -eq 3 ]; then
  ARCHIVE_FCTABLE=$3
fi

VFLD_TRG=${VFLD_DIR}/${MODEL}
[ -d ${VFLD_TRG} ] || mkdir -p ${VFLD_TRG}
cd ${VFLD_TRG}

# Define a function to untar files for local models
fn_local_untar() {
  
  PATHIN=$1
  TNAMEIN=$2
  YMDIN=$3

  numfiles=$(ls ${PATHIN}/vfld${TNAMEIN}${YMDIN}??.tar.gz | wc -l)

  if [ "$numfiles" -gt 0 ]; then
    gunzip -f *.gz
    find . -type f -name "*.tar" -exec tar -xf {} \;
    rm -f vfld${TNAMEIN}${YMDIN}*.tar
    rm -f vfld${TNAMEIN}${YMDIN}*.tar.gz
  else
    echo "Could not retrieve vfld${TNAMEIN}${YMDIN}??.tar.gz from archive, exiting"
    exit 0
  fi

}

######################################################
# Retrieve the vfld data
######################################################

if [ "$MODEL" = "IFSHRES" ]; then

  # Name as it appears in the untarred vfld files
  CURNAME=EC9

  # Target file names
  GNAME=vfldEC9${YMD}.tar.gz
  TNAME=vfldEC9${YMD}.tar

  # Copy over data from ECFS
  rm -f ${VFLD_TRG}/vfldEC9${YMD}*
  echo "Copy $GNAME from ECFS"
  if [ ${YYYY} -eq 2022 ] && [ ${MM} -lt 9 ]; then
    ecp ec:/hlam/vfld/HRES/${YYYY}/${MM}/${GNAME} ${VFLD_TRG}/
  else
    ecp ec:/hlam/vfld_bologna/HRES/${YYYY}/${MM}/${GNAME} ${VFLD_TRG}/
  fi

  # Untar etc
  if [ -s ${VFLD_TRG}/${GNAME} ]; then
     gunzip ${GNAME}
     tar -xf ${TNAME}
     rm ${TNAME}
  else 
    echo "Could not retrieve $GNAME from ECFS, exiting"
    exit 0
  fi

elif [ "$MODEL" = "ECDS" ]; then

  if [ ${YYYY} -eq 2022 ] && [ ${MM} -lt 11 ]; then
    # Name as it appears in the untarred vfld files
    CURNAME=cca_dini25a_l90_arome_3dvar_v1
    # NB: This additional step probably isn't required in general
    # Copy from the verification archive to a temporary location!!!
    echo "Copy $YMD files from local ECDS archive"
    cp /ec/res4/scratch/duuw/verification/vfld/${CURNAME}/vfld${CURNAME}${YMD}???? ${VFLD_TRG}/
  else 
    CURNAME=ecds_v1 # Untarred vfld files
    echo "Copy $YMD files from hm_home"
    #cp /ec/res4/scratch/duuw/hm_home/${CURNAME}/archive/extract/vfld${CURNAME}${YMD}??.tar.gz ${VFLD_TRG}/
    cp /ec/res4/hpcperm/duuw/hm_home/${CURNAME}/parchive/archive/extract/vfld${CURNAME}${YMD}??.tar.gz ${VFLD_TRG}/
    fn_local_untar ${VFLD_TRG} ${CURNAME} ${YMD} 
  fi

elif [ "$MODEL" = "KNMI_oper" ]; then

  CURNAME=trunk_r17057_updatembr000 # Untarred vfld files
  TNAME=trunk_r17057_update # Tarred names, only used in fn_local_untar below

  if [ ${YYYY} -eq 2022 ] && [ ${MM} -lt 11 ]; then
    echo "Copy $YMD files from local ECDS archive"
    cp /ec/res4/scratch/duuw/verification/vfld/vflddatatrunk_r17057_update/vfld${CURNAME}${YMD}???? ${VFLD_TRG}/
  else 
    echo "Copy $YMD files from nkc atos"
    cp /ec/scratch/nkc/oprdata/vfld${TNAME}${YMD}??.tar.gz ${VFLD_TRG}/
    fn_local_untar ${VFLD_TRG} ${TNAME} ${YMD} 
  fi

elif [ "$MODEL" = "METIE_oper" ]; then
 
  CURNAME=IREPSmbr000
  if [ ${YYYY} -eq 2022 ] && [ ${MM} -lt 11 ]; then
    echo "Copy $YMD files from local ECDS archive"
    cp /ec/res4/scratch/duuw/verification/vfld/${CURNAME}/vfld${CURNAME}${YMD}???? ${VFLD_TRG}/
  else
    # Note - this works due to ie group access
    echo "Copy $YMD files from zie archive"
    cp /ec/ws1/tc/zie/tcwork/hm_home/IREPS/archive/extract/mbr000/vfld${CURNAME}${YMD}??.tar.gz ${VFLD_TRG}/
    fn_local_untar ${VFLD_TRG} ${CURNAME} ${YMD}  
  fi

elif [ "$MODEL" = "DMI_oper" ]; then

  CURNAME=enea43h22mbr000 
  echo "Copy $YMD files from local ECDS archive"
  cp /ec/res4/scratch/duuw/verification/vfld/${CURNAME}/vfld${CURNAME}${YMD}???? ${VFLD_TRG}/

elif [ "$MODEL" = "DMI_IGB" ]; then

  CURNAME=igb40h11
  echo "Copy $YMD files from local ECDS archive"
  cp /ec/res4/scratch/duuw/verification/vfld/${CURNAME}/vfld${CURNAME}${YMD}???? ${VFLD_TRG}/

elif [ "$MODEL" = "IMO_oper" ]; then

  CURNAME=op38h1nosice
  if [ ${YYYY} -eq 2022 ] && [ ${MM} -lt 11 ]; then
    echo "Copy $YMD files from local ECDS archive"
    cp /ec/res4/scratch/duuw/verification/vfld/op3812/vfld${CURNAME}${YMD}???? ${VFLD_TRG}/
  else
    echo "What to do for IMO? Exiting"
    exit 0
  fi

else

  echo "The model $MODEL is not considered, exiting"
  exit 0

fi

######################################################
# Do some file renaming
######################################################

# Do some file renaming via a link
tgfile=vfld${CURNAME}${YMD}????

echo "Start file linking to rename the vfld"

for fname in ${tgfile}; do

linkfname=$(echo $fname | sed 's/'${CURNAME}'/'${MODEL}'/g')
if [ ! -f ${VFLD_TRG}/${linkfname} ]; then
  ln -s ${VFLD_TRG}/${fname} ${VFLD_TRG}/${linkfname}
fi

done

echo "File linking complete"

######################################################
# Now do the conversion of vfld to sqlite
######################################################

SDATE=${YMD}00
EDATE=${YMD}21
CONFIG=config_examples/config_ecflow_${MODEL}.yml
cd $HARP_DIR
echo "Start conversion to sqlite"
${HARP_DIR}/pre_processing/vfld2sql.R -start_date $SDATE -end_date $EDATE -config_file $CONFIG

# Now tidy up
rm ${VFLD_TRG}/vfld${CURNAME}${YMD}*
rm ${VFLD_TRG}/vfld${MODEL}${YMD}*

######################################################
# Tar the FCTABLES and archive on ECFS
######################################################

if [ "${ARCHIVE_FCTABLE}" = "yes" ] && [ -d ${FCTABLE_DIR}/${MODEL}/${YYYY}/${MM} ]; then

cd ${FCTABLE_DIR}/${MODEL}/${YYYY}/${MM}
chmod go+r FCTABLE_*_${YYYY}${MM}_*.sqlite
ARCHIVE_DIR=ec:${ARCH_ROOT}/${MODEL}/${YYYY}/${MM}
emkdir -p ${ARCHIVE_DIR} || true
echgrp uwcw ${ARCH_ROOT}/${MODEL}
echgrp uwcw ${ARCH_ROOT}/${MODEL}/${YYYY}
echgrp uwcw ${ARCH_ROOT}/${MODEL}/${YYYY}/${MM}

# Get list of parameters available
ls FCTABLE_*_${YYYY}${MM}_*.sqlite > tmp_file.txt

if [ -s tmp_file.txt ]; then

  PPS=$(awk -F "_" '{ print $2 }' tmp_file.txt | uniq)

  for PP in ${PPS}; do

    echo "Create tar file for parameter $PP and archive to ECFS"
    TARFILE=FCtable_${PP}_${MODEL}${YYYY}${MM}.tar.gz
    tar -zcf ${TARFILE} FCTABLE_${PP}_${YYYY}${MM}_*.sqlite
    #chgrp uwcw ${TARFILE}
    ecp -o ${TARFILE} ${ARCHIVE_DIR}
    echgrp uwcw ${ARCHIVE_DIR}/${TARFILE}
    rm ${TARFILE}

  done

fi

rm tmp_file.txt

else

echo "Either archiving on ECFS is switched off or an error occurred in the FCTABLE generation for $MODEL, $YMD"

fi # If directory exists and archiving is on

######################################################
# Finally, clean up old files from X months ago if desired
######################################################

if [ "$CLEAN_FCTABLE" = "yes" ] && [ $DD -eq 01 ]; then
  
  # Go back X months from the last month
  YMD_m1=`/usr/bin/date --date "$YMD 00 - 24 hours" +%Y%m%d`
  YMD_15=${YMD_m1:0:4}${YMD_m1:4:2}15
  YMDold=`/usr/bin/date --date="${YMD_15} - ${DELAY_ARCHIVE_SQLITE} month" +%Y%m%d`
  YYYYold=${YMDold:0:4}
  MMold=${YMDold:4:2}
  if [ -d ${FCTABLE_DIR}/${MODEL}/${YYYYold}/${MMold} ]; then
    echo "Remove all FCTABLE files for ${MODEL}, ${YYYYold}, ${MMold}"
    rm ${FCTABLE_DIR}/${MODEL}/${YYYYold}/${MMold}/FCTABLE_*_${YYYYold}${MMold}_*.sqlite
  else 
    echo "The directory ${FCTABLE_DIR}/${MODEL}/${YYYYold}/${MMold} does not exist, skipping the cleaning"
  fi

fi

######################################################
# End
######################################################

echo "Finished $MODEL vfld to sql conversion, exiting"

sleep 5
exit 0
