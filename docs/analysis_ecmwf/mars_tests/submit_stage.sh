#!/usr/bin/env bash
OUTDIR=$SCRATCH/mars-pull/tests
[ ! -d $OUTDIR ] && mkdir -p $OUTDIR
cp *.sh $OUTDIR
cd $OUTDIR

sbatch stage1.sh
sbatch stage2.sh
sbatch stage3.sh
