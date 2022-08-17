#!/usr/bin/env bash
OUTDIR=$SCRATCH/mars-pull/tests
[ ! -d $OUTDIR ] && mkdir -p $OUTDIR
cp retrieve?.sh $OUTDIR
cd $OUTDIR

sbatch retrieve1.sh
sbatch retrieve2.sh
sbatch retrieve3.sh
