#!/usr/bin/env bash
# check archived periods
# types: mode (monthly means)
#        dame (daily means)
# for both an and fc source files

source env.sh
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml eclib
export MARS_DATABASE="marser"
export MARS_DATABASE="marsscratch"


if [ -z $1 ]; then
  echo "Please privide 2 args:"
  echo "period for daily mean in format YYYYMM"
  echo "origin (no-ar-ce or no-ar-cw)"
  echo "Altern 3rd argument: database (current default: $MARS_DATABASE)"
  exit
else
  PERIOD=$1
  ORIGIN=$2
  [[ -n $3 ]] && export MARS_DATABASE=$3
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
NF_HL=$(echo "$NP * $N_HL" | bc)

NP=$(echo $CARRA_PAR_AN_ML | awk -F"/" '{print NF}')
NF_ML=$(echo "$NP * $N_ML" | bc)

NP=$(echo $CARRA_PAR_AN_PL | awk -F"/" '{print NF}')
NF_PL=$(echo "$NP * $N_PL" | bc)

NF_SFC=$(echo $CARRA_PAR_AN_SFC | awk -F"/" '{print NF}')

NP=$(echo $CARRA_PAR_AN_SOL | awk -F"/" '{print NF}')
NF_SOL=$(echo "$NP * $N_SOL" | bc)

#these are all instantaneous, an type
exp_an[hl]=$NF_HL
exp_an[ml]=$NF_ML
exp_an[pl]=$NF_PL
exp_an[sfc]=$NF_SFC
exp_an[sol]=$NF_SOL

#instantaneous and accumulated, fc type
NP1=$(echo $CARRA_PAR_FC_SFC_MM | awk -F"/" '{print NF}')
exp_fc[sfc_ins_mm]=$NP1
#echo "exp fc sfc_ins_mm: ${exp_fc[sfc_ins_mm]}"

NP2=$(echo $CARRA_PAR_FC_SFC_IN | awk -F"/" '{print NF}')
exp_fc[sfc_ins]=$NP2
#echo "exp fc sfc_ins: ${exp_fc[sfc_ins]}"

NP3=$(echo $CARRA_PAR_FC_ACC | awk -F"/" '{print NF}')
exp_fc[sfc_acc]=$NP3
#echo "exp fc sfc_acc: ${exp_fc[sfc_acc]}"

list_an_daily()
{
 FTYPE=an
 FILE=daily_mean_${ORIGIN}_${FTYPE}_${LTYPE}_${DATE}_ret.grib2
# retrieve
#mars << EOF
#retrieve,
#database=marsscratch,
#class=rr,
#date=$DATE,
#expver=prod,
#levelist=15,
#levtype=hl,
#origin=$ORIGIN,
#param=$PARAMS,
#stream=dame,
#type=an,
#target=$FILE
#EOF
mars << EOF 
list,
DATABASE   = $MARS_DATABASE,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = dame,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = $DATE,
ORIGIN     = $ORIGIN,
OUTPUT = COST
EOF
}

list_an_monthly()
{
FTYPE=an
mars << EOF 
list,
DATABASE   = $MARS_DATABASE,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = moda,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = ${PERIOD}01,
ORIGIN     = $ORIGIN,
OUTPUT = COST
EOF
}

list_fc_daily()
{
FTYPE=fc
mars << EOF 
list,
DATABASE   = $MARS_DATABASE,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = dame,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = ${DATE},
ORIGIN     = $ORIGIN,
OUTPUT = COST
EOF
}

list_fc_monthly()
{
FTYPE=fc
mars << EOF 
list,
DATABASE   = $MARS_DATABASE,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = moda,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = ${PERIOD}01,
ORIGIN     = $ORIGIN,
OUTPUT = COST
EOF
}


maxday_month
date_beg=${PERIOD}01
date_end=${PERIOD}$MAXDAY

# -------------------------------------------------------
# Checks for AN files
FTYPE=an
check_daily_an()
{
echo ">>> Checking archived daily of type: $FTYPE <<<<"
echo "No error messages after this means is all good!"
for LTYPE in hl ml pl sfc sol; do
for DATE in $(seq -w $date_beg $date_end); do
  #echo "$DATE"
  #echo "Doing $LTYPE"
  PARAMS=${par_an[$LTYPE]}
  LLIST=${level_list[$LTYPE]}
  STR=$(list_an_daily | grep "number_of_fields" | awk -F"=" '{print $2}')
  cat_mes="${STR%;}"
  expecting=${exp_an[$LTYPE]}
  #for test:
  if [ $cat_mes != $expecting ]; then 
    echo "Unexpected difference in daily means of type an $LTYPE"
    echo "Expected number in $LTYPE: $expecting and getting from MARS: $cat_mes"
  fi
done
done
}

check_monthly_an()
{
echo "Checking archived monthly of type: $FTYPE"
echo "No messages means it is all good!"
for LTYPE in hl ml pl sfc sol; do
  #echo "Doing $LTYPE"
  PARAMS=${par_an[$LTYPE]}
  LLIST=${level_list[$LTYPE]}
  STR=$(list_an_monthly | grep "number_of_fields" | awk -F"=" '{print $2}')
  cat_mes="${STR%;}"
  expecting=${exp_an[$LTYPE]}
  #for test:
  #echo "Expected number in $LTYPE: $expecting and getting from MARS: $cat_mes"
  if [ $cat_mes != $expecting ]; then 
    echo "Unexpected difference in daily means of type an $LTYPE"
  fi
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
for LTD in sfc_ins sfc_ins_mm sfc_acc ; do
  echo "Doing $LTD"
  expecting=${exp_fc[$LTD]}
  PARAMS=${par_fc[$LTD]}
  LLIST=${level_list[$LTD]}
  #list_fc_daily
for DATE in $(seq -w $date_beg $date_end); do
  #echo "$DATE"
  STR=$(list_fc_daily | grep "number_of_fields" | awk -F"=" '{print $2}')
  cat_mes="${STR%;}"
  #echo "Expected number in $LTYPE: $expecting and getting from MARS: $cat_mes"
  #for test:
  if [ $cat_mes != $expecting ]; then 
    echo "Unexpected difference in daily means of type $FTYPE $LTYPE"
    echo "Expected number in $LTD: $expecting and getting from MARS: $cat_mes"
   if [[ $LTD == sfc_ins ]] && [[ $cat_mes < 4 ]]; then #only checking if something is really fucked up
    mars << EOF 
list,
DATABASE   = $MARS_DATABASE,
CLASS      = RR,
TYPE       = $FTYPE,
STREAM     = dame,
EXPVER     = prod,
LEVTYPE    = $LTYPE,
levelist   = $LLIST,
PARAM      = $PARAMS,
DATE       = ${DATE},
ORIGIN     = $ORIGIN,
OUTPUT = COST
EOF
  fi
fi
done
done
}
check_monthly_fc()
{
LTYPE="sfc"
FTYPE=fc
echo ">>> Checking archived monthly of type: $FTYPE <<<"
echo "No error messages after this means is all good!"

for LTD in sfc_ins sfc_ins_mm sfc_acc ; do
  expecting=${exp_fc[$LTD]}
  PARAMS=${par_fc[$LTD]}
  LLIST=${level_list[$LTD]}
  echo "Doing $LTD"
  expecting=${exp_fc[$LTD]}
  PARAMS=${par_fc[$LTD]}
  LLIST=${level_list[$LTD]}
  STR=$(list_fc_monthly | grep "number_of_fields" | awk -F"=" '{print $2}')
  cat_mes="${STR%;}"
  # HARD-CODED EXCEPTION! monthly means for ptype is not included anymore, hence
  # daily and monthly means of this variable are different in size! 4 in daily, only 3 in monthly
  # setting expecting=3 in this case
  [ $LTD == "sfc_ins" ] && expecting=3 && echo "Monthly means different than daily for $LTD: $expecting. Ignoring ptype in this part"
  if [ $cat_mes != $expecting ]; then 
    echo "Unexpected difference in monthly means of type $FTYPE $LTD"
    echo "Expected number in $LTD: $expecting and getting from MARS: $cat_mes"
  fi
done
}
# -------------------------------------------------------
check_daily_an
check_monthly_an
check_daily_fc
check_monthly_fc
