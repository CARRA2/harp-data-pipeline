#!/usr/bin/env bash
# Create MARS staging script from template
# Args: YYYYYMMDD YYYYMMDD ORIGIN

SCRDIR=/ec/res4/scratch/nhd/mars-pull/
TEMPLATE=template_mars_stage.txt
if [[ -z $y ]] && [[ -z $2 ]] && [[ -z $3 ]]; then
	echo "Please provide initial, final date and origin"
	echo "Example 20210601 20210630 NO-AR-CW"
	exit 1
else
	FROMDATE=$1
	TODATE=$2
	ORIGIN=$3
fi

DESTDIR=/ec/res4/scratch/nhd/mars-pull/$ORIGIN

MARSSCR=$DESTDIR/stage_mars_${FROMDATE}_${TODATE}_${ORIGIN}.sh
sed "s/{FROMDATE}/$FROMDATE/g;s/{TODATE}/$TODATE/g;s/{ORIGIN}/$ORIGIN/g"  $TEMPLATE > $MARSSCR
chmod 755 $MARSSCR

echo "Submitting $MARSSCR"
sbatch $MARSSCR
