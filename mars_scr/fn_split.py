"""
some functions for doing the split
"""
import os
import sys
from collections import OrderedDict
import subprocess

def build_rule_extract(param:int,leveltype:int,split_file:str,outfile:str) -> None:
    str_ini = '''if ('''
    this_rule ="( paramId == "+str(param)+" && levelType == "+str(leveltype)+")"
    str_end=f''')
    {{
    write "{outfile}";
    }}
    '''
    rule = str_ini+this_rule+str_end
    with open(split_file,"w") as f:
        f.write(rule+"\n")

def call_grib_filter(split_file:str,grib_file:str,outfile:str) -> bool:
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
def call_grib_set(grib_file) -> None:
    #change the setting for all an files    
    cmd = "grib_set -s type=fc "+ grib_file + " tmp.grb2"
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to subprocess {err}")
        print(f"{cmd} failed")
        sys.exit(1)

    cmd = "mv tmp.grb2 "+ grib_file
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to subprocess {err}")
        print(f"{cmd} failed")
        sys.exit(1)

def combine_an_fc(do_path) -> None:
    from pathlib import Path
    for an_file in Path(do_path).glob('an*.grb2'): 
        #only do the files with pattern:
        #an/fc_LEVEL_PARAM_YYYYMMDD_HH.grb2
        bname = os.path.basename(an_file)
        if len(bname.split("_")) == 5:
            ltype = bname.split("_")[1]
            param = bname.split("_")[2]
            date = bname.split("_")[3]
            cycle = bname.split("_")[4].replace(".grb2","")
            matching_file = "_".join(["fc",ltype,param,date,cycle])+".grb2"
            fc_file = os.path.join(do_path, matching_file)
            #print(fc_file)
            #If I find a matching file with the same parameter, do the merge
            if os.path.isfile(fc_file):
                fname = "_".join([ltype,param,date,cycle])+".grb2"
                merge_file = os.path.join(do_path,fname)
                cmd = f"cat {an_file} {fc_file} > {merge_file}"
                print(f"merging {bname} {matching_file} > {fname}")
                #print(cmd)
                try:
                    ret=subprocess.check_output(cmd,shell=True)
                except subprocess.CalledProcessError as err:
                    print(f"Merger failed in subprocess with error {err}")
                    print(f"{cmd} failed")
                    sys.exit(1)
                #delete original files
                print(f"Deleting original files {bname} and {matching_file}")
                os.remove(an_file)
                os.remove(fc_file)

