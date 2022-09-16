"""
Extract all the paramers using grib copy
The list of parameters is in the yml file
in this directory (arxiv_fields.yml)
For each init time (00-21, every 3h)
there is a slightly different number of parameters available.

"""
import os
import sys
import yaml
from collections import OrderedDict
from rich import print
import subprocess

#list of levelType:i expected by different file types, to be
#used in the grib_filter rule
level_types = {"HL":103,"ML":105,"PL":100,"SFC":1,"SOL":151}

#these parameters are found in the AN or FC files for SFC levels, but
# the integer is not 1, as for the other fields. Hardcoding here
# until I fix it
#non_std_fields_sfc = ["151","165","166","167","207","260242","260260"]
non_std_sfc_levels={"151":101, "165":103, "166":103, "167":103,
                       "207":103, "260242":103, "260260" :103,
                       "260430": 177,"201":103, "202":103}


ARXIV_FIELDS="arxiv_fields.yml"
with open(ARXIV_FIELDS, "r") as f:
    all_fields = yaml.safe_load(f)
 
def build_rule_extract(param,leveltype,split_file,outfile) -> None:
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

def call_grib_filter(split_file,grib_file,outfile) -> None:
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
    #change the setting for all AN files    
    cmd = "grib_set -s type=fc "+ grib_file + " tmp.grb"
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to subprocess {err}")
        print(f"{cmd} failed")
        sys.exit(1)

    cmd = "mv tmp.grb "+ grib_file
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to subprocess {err}")
        print(f"{cmd} failed")
        sys.exit(1)

def combine_an_fc(do_path) -> None:
    from pathlib import Path
    for an_file in Path(do_path).glob('AN*.grb'): 
        #only do the files with pattern:
        #AN/FC_LEVEL_PARAM_YYYYMMDD_HH.grb
        bname = os.path.basename(an_file)
        if len(bname.split("_")) == 5:
            ltype = bname.split("_")[1]
            param = bname.split("_")[2]
            date = bname.split("_")[3]
            cycle = bname.split("_")[4].replace(".grb","")
            matching_file = "_".join(["FC",ltype,param,date,cycle])+".grb"
            fc_file = os.path.join(do_path, matching_file)
            #print(fc_file)
            #If I find a matching file with the same parameter, do the merge
            if os.path.isfile(fc_file):
                fname = "_".join([ltype,param,date,cycle])+".grb"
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

if __name__ == "__main__":
    #these options just for testing the diff steps
    #They will remain normally all True
    #extract_fields = True
    #merge_fields = True
    #del_orig_files = True

    import argparse
    from argparse import RawTextHelpFormatter
    parser = argparse.ArgumentParser(description='''
            Example usage: python3 call_split_grib_filter.py  -cycle 00 -date 202207 -odir $SCRATCH '''
            , formatter_class=argparse.ArgumentDefaultsHelpFormatter)

    parser.add_argument('-extract',action='store_true') #false by default. If given, extract
    parser.add_argument('-merge',action='store_true') # false by default. If given, merge
    parser.add_argument('-clean',action='store_true') # false by default. If given, delete original grb files 
    parser.add_argument('-date',metavar='Date to process', type=str, default=None, required=True)
    parser.add_argument('-cycles',metavar='cycles to process', type=str, 
                         default=None, required=True)
    parser.add_argument('-ltypes',metavar='level types to process (ML,PL,etc)', type=str, default=None, required=True)
    parser.add_argument('-ftypes',metavar='file types to process (FC or AN)', type=str, default=None, required=True)
    parser.add_argument('-bpath',metavar='basepath with the data (as well as dir with the data)', type=str, default=None, required=True)

    args = parser.parse_args()
    date = args.date
    bpath = args.bpath

    extract_fields = args.extract
    merge_fields = args.merge
    del_orig_files = args.clean

    if args.cycles == "all": 
        cycles = ["HH_"+str(i).zfill(2) for i in range(0,22,3)]
    elif "," in args.cycles:
        cycles = args.cycles.split(",")
        cycles = ["HH_"+str(i).zfill(2) for i in cycles]
    else:
        cycles = ["HH_"+args.cycles]

    if args.ltypes == "all": 
        ltypes = ["HL","ML","PL","SFC","SOL"]
    elif "," in args.ltypes:
        ltypes = args.ltypes.split(",")
    else:
        ltypes = [args.ltypes]

    if args.ftypes == "all": 
        ftypes = ["AN","FC"]
    elif "," in args.ftypes:
        ftypes = args.ftypes.split(",")
    else:
        ftypes = [args.ftypes]


    #if len(sys.argv) == 1:
    #    print("Please provide date and outdir base path (WITHOUT THE DATE PART!)")
    #    print("WARNING: crude, sys.argv-based CLI, so be careful with parameter order!")
    #    print(f"Example: 20210601 $SCRATH")
    #    sys.exit(1)
    #else:
    #    date = sys.argv[1] #"20210601"
    #    bpath = sys.argv[2]
    yyyy = date[0:4]
    mm = date[4:6]
    if len(date) == 6: # date in YYYYMMDD format, hence day
        dd = date[6:8]
        outdir = os.path.join(bpath,yyyy,mm,dd)
    else:
        outdir = os.path.join(bpath,yyyy,mm)
    if not os.path.isdir(bpath):
        print(f"WARNING: data path does not exist! {bpath}")
        sys.exit(1)
    if not os.path.isdir(outdir):
        print(f"WARNING: output path does not exist! {outdir}")
        print(f"Creating {outdir}")
        os.makedirs(outdir)
    # this loop extracts the fields listed in the yml file from the large dump files
    # extracted by the scripts generated by arxiv_ex_to_mars.sh
    if extract_fields:
        for cycle in cycles: #all_fields.keys():
            this_cycle = cycle.replace("HH_","")
            for ftype in ftypes: #all_fields[cycle]:
                for ltype in ltypes: #all_fields[cycle][ftype].keys():
                    grib_file = os.path.join(outdir,this_cycle,"_".join([ftype,ltype,date,this_cycle])+".grb")
                    #print(all_fields[cycle][ftype][ltype]["PARAM"])
                    if "/" in str(all_fields[cycle][ftype][ltype]["PARAM"]):
                        params = all_fields[cycle][ftype][ltype]["PARAM"].split("/")
                    else:
                        params = [str(all_fields[cycle][ftype][ltype]["PARAM"])] #only one param in this case
                    for param in params:
                        level_int = level_types[ltype]
                        outfile = os.path.join(outdir,this_cycle,"_".join([ftype,ltype,param,date,this_cycle])+".grb")
                        split_file = "split_rule" #"_".join([ftype,ltype,param,date])
                        #for some fields in SFC files no data was produced, since the integer
                        #identifying sfc level was not the 1 expected
                        if param in non_std_sfc_levels.keys():
                            print(f"Using different building rule with {param} in {ftype} with leveltype {ltype}")
                            build_rule_extract(param,non_std_sfc_levels[param],split_file,outfile)
                        else:    
                            build_rule_extract(param,level_types[ltype],split_file,outfile)
                        print(f"Extracting {param} from {grib_file}")
                        field_extracted = call_grib_filter(split_file,grib_file,outfile)

                        if field_extracted and ftype == "AN":
                            #This part changes the type of all AN files to "type=fc", so it all
                            # matches when being used by grib_mean
                            print(f"Doing grib_set in {outfile}")
                            call_grib_set(outfile)
                        if not field_extracted:    
                            print(f"{param} ({type(param)}) not found in {grib_file}!")
                            with open("errors_filter_"+date+".txt","a+") as ferror:
                                ferror.write(f"{outfile} missing!\n")
    #This loop will merge all the files which have common fields in AN/FC files
    if merge_fields:
        for cycle in cycles: #all_fields.keys():
            this_cycle = cycle.replace("HH_","")
            do_path = os.path.join(outdir,this_cycle)
            combine_an_fc(do_path)

    #delete original files
    if del_orig_files:
        for cycle in cycles: #all_fields.keys():
            this_cycle = cycle.replace("HH_","")
            for ftype in ftypes: # all_fields[cycle]:
                for ltype in ltypes: #all_fields[cycle][ftype].keys():
                    grib_file = os.path.join(outdir,this_cycle,"_".join([ftype,ltype,date,this_cycle])+".grb")
                    if os.path.isfile(grib_file):
                        print(f"Deleting {grib_file}")
                        os.remove(grib_file)
