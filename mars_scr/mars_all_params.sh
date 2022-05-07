#!/usr/bin/env bash
# Get a sample of all parameters for carra
origin=no-ar-ce
hh=00
version=prod
date=2021-07-01
mars -n -t << EOF
list,
      class      = RR,
      origin     = $origin,
      stream     = oper,
      type       = an/fc,
      DATE       = $date,
      time       = ${hh}00,
      levtype    = all,
      expver     = $version,
      #database   = $database,
      target     = all_codes.out,
      hide       = file/length/offset/id/missing/cost/branch/date/hdate/month/year/time,
      output     = tree
list,
      hide       = file/length/offset/id/missing/cost/branch/param/levtype/levelist/expver/type/class/stream/origin/date/time/step/number/hdate/month/year/time,
      target     = cost.out,
      output     = table
EOF


module load python3
python3 parse_mars_params.py
