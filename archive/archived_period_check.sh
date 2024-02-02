#!/usr/bin/env bash
source env.sh
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=48:00:00
#SBATCH --account=$SBU_CARRA_MEANS

ml eclib
export MARS_DATABASE="marsscratch"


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
exp_fc[sfc_ins_mm]=$(echo $CARRA_PAR_FC_SFC_MM | awk -F"/" '{print NF}')
exp_fc[sfc_ins]=$(echo $CARRA_PAR_FC_SFC_IN | awk -F"/" '{print NF}')
exp_fc[sfc_acc]=$(echo $CARRA_PAR_FC_ACC | awk -F"/" '{print NF}')



retrieve_an_daily()
{
 maxday_month
 date_beg=${PERIOD}01
 date_end=${PERIOD}$MAXDAY
for DATE in $(seq -w $date_beg $date_end); do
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
exit
done
}

echo "Checking archived daily of an type"
echo "No messages means it is all good!"
for LTYPE in hl ml pl sfc sol; do
PARAMS=${par_an[$LTYPE]}
LLIST=${level_list[$LTYPE]}
STR=$(retrieve_an_daily | grep "number_of_fields" | awk -F"=" '{print $2}')
cat_mes="${STR%;}"

expecting=${exp_an[$LTYPE]}
#for test:
#echo "Expected number in $LTYPE: $expecting and getting from MARS: $cat_mes"
if [ $cat_mes != $expecting ]; then 
  echo "Unexpected difference in daily means of type an $LTYPE"
fi
done
