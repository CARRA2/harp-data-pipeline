#!/usr/bin/env bash

#
# Calling MARS. Script takes three inputs: YYYY MM DD
# MARS is called once, but makes two retrievals:
# First it retrieves forecast steps, secondly it retrieves analysis
# Thought structure: loop over param, levtype, level
# and make one call and average procedure per loop
#

YYYY=$1
MM=$2
#DAY=$(date --date="$YEAR/$MONTH/1 + 1 month - 1 day" +"%d")
DD=$3
ORIGIN=$4 #either no-ar-ce or no-ar-cw
OUTPUT=$5 #the output file
LEVTYPE=ml
LEVEL=10
VARS=u/v
echo "MARS: Pulling period $YYYY-$MM-01 to $YYYY-$MM-$DD"

mars << EOF
retrieve,
   class=rr,
   date=$YYYY-$MM-01/to/$YYYY-$MM-$DD,
   expver=prod,
   levtype=$LEVTYPE,
   level=$LEVEL,
   origin=$ORIGIN,
   param=$VARS,
   step=1/2,
   stream=oper,
   time=0/to/21/by/3,
   type=fc,
   target="$OUTPUT"
retrieve,
   class=rr,
   date=$YYYY-$MM-01/to/$YYYY-$MM-$DD,
   expver=prod,
   levtype=$LEVTYPE,
   level=$LEVEL,
   origin=$ORIGIN,
   param=$VARS,
   step=1/2,
   stream=oper,
   time=0/to/21/by/3,
   step=0,
   type=an
EOF

