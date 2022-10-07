import os
import sys
import pandas as pd
from collections import OrderedDict
from rich.console import Console
from rich.table import Table
import subprocess
#this is the local binary of grib_mean
GMBIN="/home/nhd/scripts/carra/carra_means/src/grib_mean.x"

def calc_daily(data_path,ifile,ofile,ntime=8,nstep=3):
    """
    ntime: number of hours
    nstep: step between hours
    -i $INFILE -o $OUTFILE -k time,step -n $(($NSTEP*$NTIME))
    """
    #the grib_mean command does not seem to accept a long path
    #as output file, so I change to the local path and back
    #cmd = GMBIN + " -i " + ifile + " -o " + ofile + " -k time,step -n "+str(ntime*nstep) + " > " + ofile.replace(".grb",".log")
    # this command assumes each file for different time, and one
    # variable per time with all steps in
    cmd = GMBIN + " -i " + ifile + " -o " + ofile + " -k step  > " + ofile.replace(".grb",".log")
    cwd = os.getcwd()
    os.chdir(data_path)
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in daily mean call: {err}")
        print(f"{cmd} failed")
        sys.exit(1)

    os.chdir(cwd)

def calc_monthly(dates,files):
    pass

if __name__=="__main__":
    import argparse
    from argparse import RawTextHelpFormatter
    parser = argparse.ArgumentParser(description='''
            Example usage: python3 parse_mars_params -print_table '''
            , formatter_class=argparse.ArgumentDefaultsHelpFormatter)

    parser.add_argument('-daily_mean',action='store_true') # set to false by default. If given, print params on screen
    parser.add_argument('-month_mean',action='store_true') # set to false by default. If given, do the mars staging part
    parser.add_argument('-data_path',metavar='Path for the data',
                        type=str,
                        default=None,
                        required=False)

    args = parser.parse_args()
    data_path = args.data_path
    daily_mean = args.daily_mean
    month_mean = args.month_mean

    if data_path is None:
        print("Please provide arg for data_path)")
        sys.exit(1)
    #in case output directories do not exist
    if not os.path.isdir(data_path):
        print(f"Path {data_path} does not exist!" )
        sys.exit(1)
    

    if daily_mean:
        files = os.listdir(data_path)
        #name convention: mars_fc_235018_sfc_no-ar-ce_20210602_20210602.grb
        for f in files:
            #if f.startswith("mars_an-fc"):
            #    ifile = os.path.join(data_path,f)
            #    print(f"Doing {ifile}")
            #    ofile = f.replace("mars","daily-mean")
            #    mean_this_day = calc_daily(data_path,f,ofile)
            ifile = os.path.join(data_path,f)
            print(f"Doing {ifile}")
            ofile = "DAILY-MEAN_"+f
            calc_daily(data_path,f,ofile)
