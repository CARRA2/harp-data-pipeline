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

echo $YYYY-$MM-$DD

mars << EOF
retrieve,
   class=rr,
   date=$YYYY-$MM-01/to/$YYYY-$MM-$DD,
   expver=prod,
   levtype=ml,
   level=10,
   origin=no-ar-cw,
   param=u/v,
   step=1/2,
   stream=oper,
   time=0/to/21/by/3,
   type=fc,
   target="output.grb"
retrieve,
   class=rr,
   date=$YYYY-$MM-01/to/$YYYY-$MM-$DD,
   expver=prod,
   levtype=ml,
   level=10,
   origin=no-ar-cw,
   param=u/v,
   step=1/2,
   stream=oper,
   time=0/to/21/by/3,
   step=0,
   type=an
EOF

