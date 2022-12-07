"""
Calculate climate means during production
"""
import os
import sys
import pandas as pd
from collections import OrderedDict
import subprocess
sys.path.insert(0, os.path.abspath('../'))
from config import archive_conf
from mars_scr import fn_split as sfun
#this is the local binary of grib_mean
GMBIN="/home/nhd/scripts/carra/carra_means/src/grib_mean.x"

level_types = {"hl":103,"ml":105,"pl":100,"sfc":1,"sol":151}
non_std_sfc_levels={"151":101, "165":103, "166":103, "167":103,
                       "207":103, "260242":103, "260260" :103,
                       "260430": 177,"201":103, "202":103}

def prepare_daily_synoptic(data_path,ifile,ofile,ntime=8,nstep=3):
    """
    This one will sum up all daily
    """

def prepare_input_an_fc(grib_file:str,data_path:str,param:int,ltype:int) -> str:    
    """
    Merge the an and fc files for some parameters
    """
    #for param in params:
    an_out=os.path.join(data_path,"an_"+param+".grib2")
    fc_out=os.path.join(data_path,"fc_"+param+".grib2")
    if param in non_std_sfc_levels.keys():
        sfun.build_rule_extract(param,non_std_sfc_levels[param],"split_rule_an",an_out)
        sfun.build_rule_extract(param,non_std_sfc_levels[param],"split_rule_fc",fc_out)
    else:
        sfun.build_rule_extract(param,level_types[ltype],"split_rule_an",an_out)
        sfun.build_rule_extract(param,level_types[ltype],"split_rule_fc",fc_out)
    filtered_an = sfun.call_grib_filter("split_rule_an",grib_file,an_out)
    filtered_fc = sfun.call_grib_filter("split_rule_fc",grib_file,fc_out)
    merge_file = None
    if filtered_an and filtered_fc:
        merge_file = os.path.join(data_path,"an_fc_"+param+".grib2")
        cmd = f"cat {an_out} {fc_out} > {merge_file}"
        ret=subprocess.check_output(cmd,shell=True)
        print(f"Deleting the temporary file {an_out}")
        os.remove(an_out)
        print(f"Deleting the temporary file {fc_out}")
        os.remove(fc_out)
    return merge_file

def calc_daily_non_accum(data_path:str,date:str, cycle:str,
               params:list,ltype:str,
               merge:bool,ntime=8,nstep=3) -> None:
    """
    Do the daily mean for non-accumulated parameters
    For parameters present in both an and fc merge them first
    ntime: number of hours
    nstep: step between hours
    -i $INFILE -o $OUTFILE -k time,step -n $(($NSTEP*$NTIME))
    """
    #the grib_mean command does not seem to accept a long path
    #as output file, so I change to the local path and back
    #cmd = GMBIN + " -i " + ifile + " -o " + ofile + " -k time,step -n "+str(ntime*nstep) + " > " + ofile.replace(".grb",".log")
    # this command assumes each file for different time, and one
    # variable per time with all steps in
    day_files = os.listdir(data_path)
    files = [f for f in day_files if ltype in f]
    out_path = os.path.join(os.path.split(data_path)[0],"carra_daily_means")
    if not os.path.isdir(out_path):
        os.makedirs(out_path)
    for f in files:
        if merge:
            for param in params:
                ifile = prepare_input_an_fc(os.path.join(data_path,f),data_path,param,ltype)
                ofile = os.path.join(out_path,".".join(["day_mean",param,date,cycle.zfill(4),ltype])+".grib2")
                cmd = GMBIN + " -i " + ifile + " -o " + ofile + " -k step  > " + ofile.replace(".grib2",".log")
                cwd = os.getcwd() #save current path
                os.chdir(data_path)
                try:
                    ret=subprocess.check_output(cmd,shell=True)
                except subprocess.CalledProcessError as err:
                    print(f"Error in daily mean call: {err}")
                    print(f"{cmd} failed")
                    sys.exit(1)
                print(f"Removing the input file {ifile}")    
                os.remove(ifile) #delete the temporary merged file
                os.chdir(cwd)
        else:
            #this only happens for some sfc parameters
            print("Not merging")


def calc_monthly(dates,files):
    pass

if __name__=="__main__":
    import argparse
    from argparse import RawTextHelpFormatter
    parser = argparse.ArgumentParser(description='''
            Example usage: python3 parse_mars_params -print_table '''
            , formatter_class=argparse.ArgumentDefaultsHelpFormatter)

    parser.add_argument('-day',action='store_true') # set to false by default. If given, print params on screen
    parser.add_argument('-mon',action='store_true') # set to false by default. If given, do the mars staging part
    parser.add_argument('-accum',action='store_true') # set to false by default. If given, do the mars staging part
    parser.add_argument('-synop',action='store_true') # set to false by default. If given, do the mars staging part
    parser.add_argument('-hm_home',metavar='Path for the data', type=str, default=None, required=True)
    parser.add_argument('-dtg',metavar='DTG in format YYYYMMDDHH', type=str, default=None, required=True)
    parser.add_argument('-stream',metavar='stream name (ie, carra_NE_TU,IGB)', type=str, default=None, required=True)
    parser.add_argument('-ltype',metavar='parameter type (sfc,ml,hl,pl,or sol)', type=str, default=None, required=True)

    #cli processing
    args = parser.parse_args()
    hm_home = args.hm_home
    day_mean = args.day
    month_mean = args.mon
    stream = args.stream
    ltype = args.ltype
    dtg = args.dtg
    conf = archive_conf.yaml
    accum = args.accum
    synop = args.synop

    #select list of parameters, decide if common or not common (meaning common to an and fc)
    cycle = dtg[8:10] #cycle
    date = dtg[0:8]
    dtg_str = date + "_" + cycle
    data_path = os.path.join(hm_home,stream,dtg_str,"carra_grib2")
    print(f"Cycle in {dtg}: {cycle}")
    params_an = conf["cy"+cycle]["an"][ltype]["param"].split("/")
    params_fc = conf["cy"+cycle]["fc"][ltype]["param"].split("/")
    params_common = list(set(params_an) & set(params_fc))
    params_fc_only = list(set(params_fc) - set(params_an)) #params unique to fc
    params_an_only = list(set(params_an) - set(params_fc)) #params unique to an
    #this just for debugging for the moment. It should find differences only in sfc files
    print(f"Parameters only available in the fc files: {params_fc_only}")
    print(f"Parameters only available in the an files: {params_an_only}")
    exit(0)
    if day_mean and not accum:
        #only sfc levels have a few parameters not common to both an and fc files
        if ltype == "sfc":
            calc_daily_non_accum(data_path,date,cycle,params_fc_only,ltype,False)
            calc_daily_non_accum(data_path,date,cycle,params_an_only,ltype,False)
        else:    
            calc_daily_non_accum(data_path,date,cycle,params_common,ltype,True)

    if day_mean and accum:
        if ltype == "sfc":
            calc_daily_accum(data_path,date,cycle,params_fc_only,ltype,False)
            calc_daily_accum(data_path,date,cycle,params_an_only,ltype,False)
        else:    
            calc_daily_accum(data_path,date,cycle,params_common,ltype,True)

    #if month_mean:
    #    do_month(dtg,params_common,data_path,accum,synop_accum)
