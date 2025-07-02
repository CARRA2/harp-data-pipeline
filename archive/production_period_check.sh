#!/usr/bin/env bash
# check production periods
# for both an and fc source files

source env.sh
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS
OUTDIR=/ec/res4/scratch/nhd/CARRA/check_means_archived
[ ! -d $OUTDIR ] && mkdir -p $OUTDIR
ml eclib
export MARS_DATABASE="mars"


if [ -z $1 ]; then
  echo "Please privide 2 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  exit
else
  PERIOD=$1
  ORIGIN=$2
fi

YYYY=${PERIOD:0:4}
MM=${PERIOD:4:2}


#archive_monthly_daily_an
#archive_monthly_fc
#archive_daily_fc

declare -A par_an
declare -A par_fc
declare -A level_list
declare -A exp_an
declare -A exp_fc

#setting parameter lists and levels expected by all mars calls
par_an[hl]=$CARRA_PAR_AN_HL
par_an[ml]=$CARRA_PAR_AN_ML
par_an[pl]=$CARRA_PAR_AN_PL
par_an[sfc]=$CARRA_PAR_AN_SFC
par_an[sol]=$CARRA_PAR_AN_SOL

level_list[hl]="15/30/50/75/100/150/200/250/300/400/500"
level_list[ml]="1/2/3/4/5/6/7/8/9/10/11/12/13/14/15/16/17/18/19/20/21/22/23/24/25/26/27/28/29/30/31/32/33/34/35/36/37/38/39/40/41/42/43/44/45/46/47/48/49/50/51/52/53/54/55/56/57/58/59/60/61/62/63/64/65"
level_list[pl]="10/20/30/50/70/100/150/200/250/300/400/500/600/700/750/800/825/850/875/900/925/950/1000"
level_list[sfc]="off"
level_list[sol]="1/2"

level_list[sfc_ins]="off"
level_list[sfc_ins_mm]="off"
level_list[sfc_acc]="off"

par_fc[sfc_ins_mm]=$CARRA_PAR_FC_SFC_MM
par_fc[sfc_ins]=$CARRA_PAR_FC_SFC_IN
par_fc[sfc_acc]=$CARRA_PAR_FC_ACC

NP=$(echo $CARRA_PAR_AN_HL | awk -F"/" '{print NF}')
NF_HL=$(echo "$NP * $N_HL * 8" | bc)

NP=$(echo $CARRA_PAR_AN_ML | awk -F"/" '{print NF}')
NF_ML=$(echo "$NP * $N_ML * 8" | bc)

NP=$(echo $CARRA_PAR_AN_PL | awk -F"/" '{print NF}')
NF_PL=$(echo "$NP * $N_PL * 8" | bc)

NP=$(echo $CARRA_PAR_AN_SFC | awk -F"/" '{print NF}')
NF_SFC=$(echo "$NP * 8" | bc)

NP=$(echo $CARRA_PAR_AN_SOL | awk -F"/" '{print NF}')
NF_SOL=$(echo "$NP * $N_SOL * 8" | bc)

#these are all instantaneous, an type
exp_an[hl]=$NF_HL
exp_an[ml]=$NF_ML
exp_an[pl]=$NF_PL
exp_an[sfc]=$NF_SFC
exp_an[sol]=$NF_SOL

#instantaneous and accumulated, fc type
MAINSTEPS=14
MIDSTEPS=3 
MAINCYCLES=2
MIDCYCLES=6

#Special case here for the MINMAX. I only need 24 times per day times 5
# which is 120
# CORRECTION on 20250404: since 49 appears only on steps 3/4/5 in minmax
# listing, dropping it out of here for the moment.
# then using 4 parameters I get 24 * 4 = 96
#SPLIT=$(echo $CARRA_PAR_FC_SFC_MM | awk -F"/" '{print NF}')
SPLIT=4 #explicitly setting up here
NP=$(echo "$SPLIT * ($MAINSTEPS*$MAINCYCLES + $MIDSTEPS*$MIDCYCLES) " | bc)
NP=$(echo "$SPLIT * 24"| bc)
exp_fc[sfc_ins_mm]=$NP
echo "Expected number of fields in the listing for minmax $NP (excluding 49, wind gust)"

SPLIT=$(echo $CARRA_PAR_FC_SFC_IN | awk -F"/" '{print NF}')
NP=$(echo "$SPLIT * ($MAINSTEPS*$MAINCYCLES + $MIDSTEPS*$MIDCYCLES) " | bc)
exp_fc[sfc_ins]=$NP

SPLIT=$(echo $CARRA_PAR_FC_ACC | awk -F"/" '{print NF}')
NP=$(echo "$SPLIT * ($MAINSTEPS*$MAINCYCLES + $MIDSTEPS*$MIDCYCLES) " | bc)
exp_fc[sfc_acc]=$NP


list_an_daily()
{
 FTYPE=an
mars << EOF 
list,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = oper,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = $DATE,
ORIGIN     = $ORIGIN,
OUTPUT = COST
EOF
}

list_fc_daily()
{
FTYPE=fc
#TIME       = 0/to/21/by/3,
mars << EOF 
list,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = oper,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = ${DATE},
ORIGIN     = $ORIGIN,
OUTPUT     = COST
EOF
}

list_fc_daily_minmax()
{
FTYPE=fc
#since parameter 49 (wind gust) uses steps 3/4/5 and not 1/2/3 this
# is excluded here
mars << EOF 
list,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = oper,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = 201/202/260646/260647,
DATE       = ${DATE},
STEP       = 1/2/3,
TIME       = 0000/0300/0600/0900/1200/1500/1800/2100,
ORIGIN     = $ORIGIN,
OUTPUT     = COST
EOF
}

list_fc_daily_minmax_49()
{
FTYPE=fc
#OUTPUT     = COST
mars << EOF 
list,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = oper,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
PARAM      = 49,
DATE       = ${DATE},
STEP       = 3/4/5,
TIME       = 0000/0300/0600/0900/1200/1500/1800/2100,
ORIGIN     = $ORIGIN,
EOF
}


list_daily_table()
{
mars << EOF 
list,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = oper,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = $DATE,
ORIGIN     = $ORIGIN
EOF
}

list_daily_table_minmax()
{
mars << EOF 
list,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = oper,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = $DATE,
STEP       = 1/2/3,
TIME       = 0000/0300/0600/0900/1200/1500/1800/2100,
ORIGIN     = $ORIGIN
EOF
}

list_daily_table_minmax_49()
{
mars << EOF 
list,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = oper,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = 49,
DATE       = $DATE,
STEP       = 3/4/5,
TIME       = 0000/0300/0600/0900/1200/1500/1800/2100,
ORIGIN     = $ORIGIN
EOF
}
maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY

# -------------------------------------------------------
# Checks for AN files
check_daily_an()
{
FTYPE=an
echo ">>> Checking archived daily of type: $FTYPE <<<<"
echo "No error messages after this means is all good!"
for LTYPE in hl ml pl sfc sol; do
  echo "LEVEL: $LTYPE"
for DATE in $(seq -w $date_beg $date_end); do
  PARAMS=${par_an[$LTYPE]}
  LLIST=${level_list[$LTYPE]}
  STR=$(list_an_daily | grep "number_of_fields" | awk -F"=" '{print $2}')
  cat_mes="${STR%;}"
  expecting=${exp_an[$LTYPE]}
  #echo "DATE: $DATE getting (expecting) $cat_mes ($expecting)"
  #for test:
  if [ $cat_mes != $expecting ]; then 
    echo "Unexpected difference in daily means of type an $LTYPE on $DATE"
    echo "Expected number in $LTYPE: $expecting and getting from MARS: $cat_mes"
    [ ! -d $OUTDIR/$ORIGIN ] && mkdir -p $OUTDIR/$ORIGIN
    list_daily_table > $OUTDIR/$ORIGIN/missing_${FTYPE}_${DATE}_${LTYPE}.txt
  fi
done
done
}

# -------------------------------------------------------
# Checks for FC files
check_daily_fc()
{
LTYPE="sfc"
FTYPE=fc
echo ">>> Checking archived daily of type: $FTYPE <<<"
echo "No error messages after this means is all good!"
#for LTD in sfc_ins sfc_ins_mm sfc_acc ; do
  echo "LEVEL $LTD"
  expecting=${exp_fc[$LTD]}
  PARAMS=${par_fc[$LTD]}
  LLIST=${level_list[$LTD]}
for DATE in $(seq -w $date_beg $date_end); do
   if [ $LTD == sfc_ins_mm ]; then
  STR=$(list_fc_daily_minmax | grep "number_of_fields" | awk -F"=" '{print $2}')
   else
  STR=$(list_fc_daily | grep "number_of_fields" | awk -F"=" '{print $2}')
   fi
  cat_mes="${STR%;}"
  #echo "DATE: $DATE getting (expecting) $cat_mes ($expecting)"
  if [ $cat_mes != $expecting ]; then 
    echo "Unexpected difference in daily means of type $FTYPE $LTYPE for $DATE"
    echo "Expected number in $LTD: $expecting and getting from MARS: $cat_mes"
    [ ! -d $OUTDIR/$ORIGIN ] && mkdir -p $OUTDIR/$ORIGIN
    if [ $LTD == sfc_ins_mm ]; then
      list_daily_table_minmax > $OUTDIR/$ORIGIN/missing_${FTYPE}_${DATE}_${LTD}.txt
    else
      list_daily_table > $OUTDIR/$ORIGIN/missing_${FTYPE}_${DATE}_${LTD}.txt
    fi
  fi
done
#done #LTD
}

check_daily_fc_49()
{
LTYPE="sfc"
FTYPE=fc
echo ">>> Checking archived daily of type: $FTYPE <<<"
echo "No error messages after this means is all good!"
#for LTD in sfc_ins sfc_ins_mm sfc_acc ; do
  echo "LEVEL $LTD"
  expecting=${exp_fc[$LTD]}
  PARAMS=${par_fc[$LTD]}
  LLIST=${level_list[$LTD]}
for DATE in $(seq -w $date_beg $date_end); do
  #STR=$(list_fc_daily_minmax | grep "number_of_fields" | awk -F"=" '{print $2}')
  STR=list_fc_daily_minmax_49 # | grep "number_of_fields" | awk -F"=" '{print $2}')
  cat_mes="${STR%;}"
  #echo "DATE: $DATE getting (expecting) $cat_mes ($expecting)"
  if [ $cat_mes != $expecting ]; then 
    echo "Unexpected difference in daily means of type $FTYPE $LTYPE for $DATE"
    echo "Expected number in $LTD: $expecting and getting from MARS: $cat_mes"
    [ ! -d $OUTDIR/$ORIGIN ] && mkdir -p $OUTDIR/$ORIGIN
      list_daily_table_minmax_49 # > $OUTDIR/$ORIGIN/missing_${FTYPE}_${DATE}_${LTD}.txt
  fi
done
#done #LTD
}


## Check all periods

## Check all periods
if [ $PERIOD == 000000 ] ; then
echo "Doing all periods from 1990 to 2023"
# -------------------------------------------------------
for YYYY in $(seq -w 1991 2023); do
  for MM in $(seq -w 1 12); do
    maxday_month
    PERIOD=${YYYY}${MM}
    echo "####### PERIOD: ${PERIOD} and DOMAIN: $ORIGIN ########"
    date_beg=${PERIOD}01
    date_end=${PERIOD}$MAXDAY
    check_daily_an
    LTD=sfc_ins_mm
    check_daily_fc
  done 
done
YYYY=1990
for MM in $(seq -w 09 12); do
  maxday_month
  PERIOD=${YYYY}${MM}
  echo "####### PERIOD: ${PERIOD} and DOMAIN: $ORIGIN ########"
  date_beg=${PERIOD}01
  date_end=${PERIOD}$MAXDAY
  LTD=sfc_ins_mm
  check_daily_fc
done
else

  echo "Doing $PERIOD on $ORIGIN"
  #all analysis 
  #echo "----------------------------------------------"
  #echo "Checking all analysis daily means"
  #echo "----------------------------------------------"
  #check_daily_an
  #echo "----------------------------------------------"
  
  #min max for fc
  echo "----------------------------------------------"
  echo "Checking all minmax daily means"
  echo "----------------------------------------------"
  LTD=sfc_ins_mm
  #check_daily_fc
  echo "----------------------------------------------"
  check_daily_fc_49
  #list_fc_daily_minmax_49
  exit
  #instantaneous for fc
  LTD=sfc_ins
  check_daily_fc
  
  #accumulated for fc
  LTD=sfc_acc
  check_daily_fc

fi
