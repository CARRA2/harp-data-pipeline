"""
Calculate climate means during production
"""
import os
import sys
import pandas as pd
from collections import OrderedDict
import subprocess
from calendar import monthrange
#this is the local binary of grib_mean
GMBIN="/home/nhd/scripts/carra/carra_means/src/grib_mean.x"

# Instantaneous parameters
inst_params = {
               "hl":"10/54/130/157/246/247/3031",
               "ml":"75/76/130/131/132/133/246/247/260028/260155/260257",
               "pl":"60/75/76/129/130/131/132/157/246/247/3014/260028/260238/260257",
               "sfc":"31/33/34/134/151/165/166/167/172/173/207/235/3020/3073/3074/3075/174008/228002/228141/228164/260057/260107/260108/260242/260260/260430/260509",
               "sol":"260199"
        }

# Instantaneous parameters,levels
inst_levels = {
               "hl":"10/54/130/157/246/247/3031",
               "ml":"65/64/63/62/61/60/59/58/57/56/55/54/53/52/51/50/49/48/47/46/45/44/43/42/41/40/39/38/37/36/35/34/33/32/31/30/29/28/27/26/25/24/23/22/21/20/19/18/17/16/15/14/13/12/11/10/9/8/7/6/5/4/3/2/1",
               "pl":"1000/950/925/900/875/850/825/800/750/700/600/500/400/300/250/200/150/100/70/50/30/20/10",
               "sol":"2/1"
               }

def rule_ext_date(date: str,
                       split_file: str,
                       outfile: str) -> None:
    str_ini = '''if ('''
    this_rule ="( date == "+date+")"
    str_end=f''')
    {{
    write "{outfile}";
    }}
    '''
    rule = str_ini+this_rule+str_end
    with open(split_file,"w") as f:
        f.write(rule+"\n")

def prepare_input(date: str,
                     split_file:str,
                     grib_file:str,
                     outfile: str) -> bool:

    rule_ext_date(date,split_file,outfile)

    cmd = "grib_filter "+split_file+" "+grib_file

    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to subprocess {err}")
        print(f"{cmd} failed")
        sys.exit(1)
    #check if the file was generated. Sometimes
    # grib_filter does not produce any error but no data is found
    if os.path.isfile(outfile):
        return True
    else:
        return False


def merge_cycles(data_path:str, 
                 domain:str,
                 period:str,
                 date:str) -> list:
    """
    Merge the cycles for a given variable and date
    Return all merged files
    """
    merged_files=[]
    cycles = [str(cy).zfill(2) for cy in range(0,22,3)]
    for ltype in ["ml","hl","pl","sfc","sol"]:
        section=inst_params[ltype].split("/")
        for param in section:
            #this loop will create a merged file with all the cycles data
            #for the parameter param
            ofile_merged = os.path.join(data_path,domain,period[0:4],period[4:6],"an_"+ltype+"_"+param+"_"+date+".grib2")
            if not os.path.isfile(ofile_merged): #only do it if not done already
                print(f"Generating {ofile_merged} with all cycles for {date}")
                m_files = [os.path.join("_".join(["an",ltype,param,period,cy])+".grib2") for cy in cycles]
                #these are all the paths for all the cycles on this month:
                m_paths = [os.path.join(data_path,domain,period[0:4],period[4:6],f.split("_")[4].replace(".grib2",""),f) for f in m_files]
                files_to_merge=[]
                for mfile in m_paths:
                    this_file = os.path.split(mfile)[-1]
                    this_cycle = this_file.split("_")[4].replace(".grib2","")
                    tmp_ofile = "_".join(["tmp",ltype,param,date,this_cycle])+".grib2"
                    print(f"Temporary file: {tmp_ofile}")
                    tmp_ofile_path = os.path.join(data_path,domain,period[0:4],period[4:6],tmp_ofile)
                    merged = prepare_input(date,"split_date",mfile,tmp_ofile_path)
                    if merged:
                        files_to_merge.append(tmp_ofile_path)
                #all the files to cat into ofile_merged:        
                m_string = " ".join(files_to_merge)
                cmd = "cat " + m_string + " > "+ofile_merged
                try:
                    ret=subprocess.check_output(cmd,shell=True)
                    print("Deleting temporary files after merge")
                    for f in files_to_merge:
                        os.remove(f)
                    merged_files.append(ofile_merged)    
                except subprocess.CalledProcessError as err:
                    print(f"Error in daily mean call: {err}")
                    print(f"{cmd} failed")
                    sys.exit(1)
            else:
                print(f"{ofile_merged} already generated")
                merged_files.append(ofile_merged)    
    return merged_files            

def calc_daily_non_accum(input_files:list,
                         data_path:str,
                         domain: str,
                         period: str,
                          ntime=8,nstep=1) -> None:
    """
    Do the daily mean for non-accumulated parameters
    nstep: step between hours
    -i $INFILE -o $OUTFILE -k time,step -n $(($NSTEP*$NTIME))
    """
    #the grib_mean command does not seem to accept a long path
    #as output file, so I change to the local path and back

    #out_path = os.path.join(data_path,domain,period,"carra_daily_means")
    #if not os.path.isdir(out_path):
    #    os.makedirs(out_path)
    cwd = os.getcwd() #save current path
    #os.chdir(data_path)
    nvals = ntime*nstep #expected number of values per day    
    for ifile in input_files:
        fname = os.path.split(ifile)[-1]
        param = fname.split("_")[2]
        ltype = fname.split("_")[1]
        ofile = os.path.join(data_path,domain,period[0:4],period[4:6],".".join(["day_mean",param,ltype,date])+".grib2")
        cmd = GMBIN + " -i " + ifile + " -o " + ofile + " -k time,step -n "+str(nvals)+" > " + ofile.replace(".grib2",".log")
        try:
            ret=subprocess.check_output(cmd,shell=True)
        except subprocess.CalledProcessError as err:
            print(f"Error in daily mean call: {err}")
            print(f"{cmd} failed")
            sys.exit(1)
        print(f"Deleting the input file {ifile}")    
        os.remove(ifile) 
    #os.chdir(cwd)


def calc_monthly(dates,files):
    pass

if __name__=="__main__":
    import argparse
    from argparse import RawTextHelpFormatter
    parser = argparse.ArgumentParser(description='''
            Example usage: python3 parse_mars_params -print_table '''
            , formatter_class=argparse.ArgumentDefaultsHelpFormatter)

    parser.add_argument('-accum',action='store_true') # set to false by default. If given, do accum variables
    parser.add_argument('-data_path',metavar='Path for the data', type=str, default=None, required=True)
    parser.add_argument('-period',metavar='month and year in format YYYYMM', type=str, default=None, required=True)
    parser.add_argument('-domain',metavar='domain name (ie, no-ar-ce or no-ar-cw)', type=str, default=None, required=True)
    #parser.add_argument('-ltype',metavar='parameter type (sfc,ml,hl,pl,or sol)', type=str, default=None, required=True)

    #cli processing
    args = parser.parse_args()
    domain = args.domain
    period = args.period
    accum = args.accum
    data_path = args.data_path
    #data_path = os.path.join(args.data_path,domain,period[0:4],period[4:6])

    #calculate dates for given period
    days_in_month = monthrange(int(period[0:4]),int(period[4:6]))[1]
    day_start=1 #just for testing now
    dates = [period+str(dd).zfill(2) for dd in range(day_start,days_in_month+1)]
    for date in dates:
        print(f"Processing date: {date}")
        merged_files = merge_cycles(data_path, domain,period,date)
        if len(merged_files) != 0:
            calc_daily_non_accum(merged_files,
                             data_path, domain, period)
        else:
            print("No files to process!")
