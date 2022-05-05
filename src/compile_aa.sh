#!/usr/bin/env bash
# Compile the code in aa

rm -f grib_mean.x

F90="gfortran -fPIC -fdefault-real-8 -fdefault-double-8 -O3 -g"
module load ecmwf-toolbox/2022.03.0.1
module load eclib

$F90 -o grib_mean.x link.f90 grib_mean.f90 $ECCODES_LIB $ECCODES_INCLUDE  $ECLIB
rm -f *.o *.mod

