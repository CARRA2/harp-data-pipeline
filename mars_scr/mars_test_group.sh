#!/usr/bin/env bash
#SBATCH --error=/ec/res4/scratch/nhd/mars-pull/mars.err
#SBATCH --output=/ec/res4/scratch/nhd/mars-pull/mars.out
#SBATCH --job-name=mars_call
job_name=mars-call
wrkdir=$SCRATCH/mars-pull
# Test pulling many params
origin=no-ar-ce
hh=00
version=prod
date=2020-07-01
#type=an,
#mars << EOF
#retrieve,
#     class=rr,
#     date=$date,
#     expver=$version,
#     levtype=hl,
#     type=fc,
#     origin=no-ar-cw,
#     param=10/130/157/246/247/3031/54,
#     levels=100/15/150/200/250/30/300/400/50/500/75,
#     stream=oper,
#     target="$wrkdir/output_stream.grb"
#EOF

#sbatch --job-name=$job_name --output=$wrkdir/mars.out --export=A=$A,b=$b jobscript.sbatch

#test for fc data
mars << EOF
    retrieve,
    date=$date,
    class=rr,
    expver=prod,
    levtype=hl,
    origin=no-ar-ce,
    stream=oper,
    type=fc,
    param=10/130/157/246/247/3031/54,
    levelist=100/15/150/200/250/30/300/400/50/500/75,
    step=1/12/15/18/2/21/24/27/3/30/4/5/6/9,
    target="$wrkdir/output_stream_fc.grb"
EOF

mars << EOF
    retrieve,
    date=$date,
    class=rr,
    expver=prod,
    levtype=hl,
    origin=no-ar-ce,
    stream=oper,
    type=an,
    param=10/130/157/246/247/3031/54,
    levelist=100/15/150/200/250/30/300/400/50/500/75,
    target="$wrkdir/output_stream_an.grb"

