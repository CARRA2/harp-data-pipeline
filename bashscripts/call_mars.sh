#!/usr/bin/env bash

#
# Calling MARS. Script takes three inputs: YYYY MM DD
# MARS is called once, but makes two retrievals:
# First it retrieves forecast steps, secondly it retrieves analysis
# Thought structure: loop over param, levtype, level
# and make one call and average procedure per loop
#

#YYYY=$1
#MM=$2
#DAY=$(date --date="$YEAR/$MONTH/1 + 1 month - 1 day" +"%d")
#DD=$3
DATES=$1
ORIGIN=$2 #either no-ar-ce or no-ar-cw
OUTPUT=$3 #the output file
# Orig test
LEVTYPE=ml
#LEVEL=10
#PARAMS=u/v
#PARAMS=130/131/132/133/246/247/260028/260155/260257/75/76
PARAMS=130/131/132/133/246
LEVEL=1/10/11/12/13/14/15/16/17/18/19/2/20/21/22/23/24/25/26/27/28/29/3/30/31/32/33/34/35/36/37/38/39/4/40/41/42/43/44/45/46/47/48/49/5/50/51/52/53/54/55/56/57/58/59/6/60/61/62/63/64/65/7/8/9

#Test first group
LEVTYPE=hl
PARAMS=10/130/157/246/247/3031/54
LEVEL=100/15/150/200/250/30/300/400/50/500/75


echo "MARS: Pulling period $YYYY-$MM-01 to $YYYY-$MM-$DD"

mars << EOF
retrieve,
   class=rr,
   #date=$YYYY-$MM-01/to/$YYYY-$MM-$DD,
   date=$DATES,
   expver=prod,
   levtype=$LEVTYPE,
   level=$LEVEL,
   origin=$ORIGIN,
   param=$PARAMS,
   step=1/2,
   stream=oper,
   time=0/to/21/by/3,
   type=fc,
   target="$OUTPUT"
retrieve,
   class=rr,
   #date=$YYYY-$MM-01/to/$YYYY-$MM-$DD,
   date=$DATES,
   expver=prod,
   levtype=$LEVTYPE,
   level=$LEVEL,
   origin=$ORIGIN,
   param=$PARAMS,
   step=1/2,
   stream=oper,
   time=0/to/21/by/3,
   step=0,
   type=an
EOF

