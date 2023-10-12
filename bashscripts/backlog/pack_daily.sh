#!/usr/bin/env bash
#SBATCH --error=pack_means.%j.err
#SBATCH --output=pack_means.%j.out
#SBATCH --job-name=pack_means_day
#SBATCH --qos=nf

YEARS=(2020)
M_ini=10
M_end=12
CWD=$PWD

count_again()
{
 messages=()
 for F in daily_*_${level}_*grib2; do
  COUNT=$(grib_count $F)
  messages+=($F: $COUNT \n)
  echo "$F has $COUNT fields"
 done
 echo "Total number of days available: ${#messages[@]}"
}

do_packing()
{
ml ecmwf-toolbox
for origin in no-ar-ce no-ar-cw;do
  for year in ${YEARS[@]}; do
    for month in $(seq -w $M_ini $M_end); do
      cd $CWD/$origin/$year/$month
      for level in hl ml pl sfc sol; do
      echo "Doing processing in $PWD, level $level"
      TBALL=daily_means_${level}.tgz
      if [ ! -f ./$TBALL ];then
       count_again
       tar czvf $TBALL daily_*_${level}_*grib2
      fi
      done
    done
    cd ..
  done
done
}

clean()
{
    for origin in no-ar-ce no-ar-cw;do
      for year in ${YEARS[@]}; do
        for month in $(seq -w 1 12); do
          cd $CWD/$origin/$year/$month
          for level in hl ml pl sfc sol; do
          echo "Deleting daily files for $level"
          rm -f daily_*_${level}_*grib2
          done
        done
        cd ..
      done
    done
}
check_sizes()
{
#min sizes
units_big=(M G)
for origin in no-ar-ce no-ar-cw;do
  for year in ${YEARS[@]}; do
    for month in $(seq -w 1 12); do
      cd $CWD/$origin/$year/$month
      for level in hl ml pl sfc sol; do
      echo "Doing processing in $PWD, level $level"
      TBALL=daily_means_${level}.tgz
      if [ -f ./$TBALL ]; then
        STRING=$(du -sh ./$TBALL | awk '{print $1}')
        UNIT=$(echo $STRING | grep -Eo '[[:alpha:]]+')
        SIZE=$(du -sh ./$TBALL | grep -Eo '[+-]?[0-9]+([.][0-9]+)?')
        if [[ ${units_big[@]} =~ $UNIT ]]; then
             echo " " #"Big enough: $SIZE $UNIT"
        else
             echo "$TBALL too small: $SIZE $UNIT. Probably empty"
        fi
      else 
        echo "$TBALL missing!"
      fi
      done
    done
    cd ..
  done
done
}


do_packing

#clean
#check_sizes
