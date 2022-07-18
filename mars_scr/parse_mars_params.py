import os
import sys
import pandas as pd
from collections import OrderedDict
from rich.console import Console
from rich.table import Table
import subprocess

def df_to_doctable(df,docfile) -> None:
    """
    Convert pandas dataframe into word document
    with a table. This saves me time when
    I need to include table in a google doc
    """
    import docx
    if os.path.exists(docfile):
        doc = docx.Document(docfile)
    else:
        doc = docx.Document()
    # add a table to the end and create a reference variable
    # extra row is so we can add the header row
    t = doc.add_table(df.shape[0]+1, df.shape[1])
    t.style = 'Table Grid'

    # add the header rows.
    for j in range(df.shape[-1]):
        t.cell(0,j).text = df.columns[j]

    # add the rest of the data frame
    for i in range(df.shape[0]):
        for j in range(df.shape[-1]):
            t.cell(i+1,j).text = str(df.values[i,j])

    # save the doc
    doc.save(docfile)

def read_params_list(input_file,print_table) -> pd.DataFrame:
    """
    Reads the list of parameters extracted from mars in input_file
    Returns a dataframe with the data separated in types, levels and variables
    If print_table true it will print the table on the console
    """
    all_data=OrderedDict()
    cols=["type","params","leveltype","levellist","step"]
    table = Table(title="parameters")
    for col in cols:
        all_data[col]=[]
        table.add_column(col)
    with open(input_file,"r") as f:
        for line in f.readlines():
            #Note that not all damn lines follow the same order of elements!
            #if, in some lines type is followed by step and in other type followed by param
            #Example:
            # ['class=rr', 'expver=prod', 'levtype=ml', 'origin=no-ar-ce', 'stream=oper', 'type=an', 'param=130/131/132/133/246/247/260028/260155/260257/75/76', 'levelist=1/10/11/12/13/14/15/16/17/18/19/2/20/21/22/23/24/25/26/27/28/29/3/30/31/32/33/34/35/36/37/38/39/4/40/41/42/43/44/45/46/47/48/49/5/50/51/52/53/54/55/56/57/58/59/6/60/61/62/63/64/65/7/8/9\n']
            #print(line)
            split_line = line.split(",")

            str_match = list(filter(lambda x: 'levtype=' in x, split_line))
            this_level=str_match[0].split("=")[1].strip() #remove any returns
            all_data["leveltype"].append(this_level)

            #Searching for type I will get two results, ie ['levtype=hl', 'type=an']
            #take shortest ele,ent
            str_match = list(filter(lambda x: 'type=' in x, split_line))
            str_match = [i for i in str_match if len(i)==7]
            this_type=str_match[0].split("=")[1].strip()
            all_data["type"].append(this_type)

            str_match = list(filter(lambda x: 'param=' in x, split_line))
            this_param=str_match[0].split("=")[1].strip()
            all_data["params"].append(this_param)

            if "sfc" in line:
                this_llist = "None"
            else:
                str_match = list(filter(lambda x: 'levelist=' in x, split_line))
                this_llist=str_match[0].split("=")[1].strip()
            all_data["levellist"].append(this_llist)

            if "step" in line:
                str_match = list(filter(lambda x: 'step=' in x, split_line))
                this_step=str_match[0].split("=")[1].strip()
            else:    
                this_step="0"
            all_data["step"].append(this_step)
            if len(this_param) > 80 and print_table:
                print(f"Warning: {this_param} list too long to print on screen!")
            table.add_row(f"{this_type}",f"{this_param}",f"{this_level}",f"{this_llist}",f"{this_step}")
    df = pd.DataFrame(all_data,columns=cols)
    if print_table:
        console=Console()
        console.print(table)
        #this just to print the list of sfc params, which is way too long
        print(df[df["leveltype"] == "sfc"].to_markdown())
        print(df.to_markdown())
    return df

def mars_retrieve_an_fc(dates,levtype,level,param,step_fc,origin,output,mars_script):
    """
    This function retrieves both an and fc files in one call
      step=1/2,

    """
    if levtype == "sfc":
        script = '''
    mars << EOF
retrieve,
  class=rr,
  date='''+dates+''',
  expver=prod,
  levtype='''+levtype+''',
  origin='''+origin+''',
  param='''+param+''',
  step='''+step_fc+''',
  stream=oper,
  time=0/to/21/by/3,
  type=fc,
  target="'''+output+'''"
retrieve,
  class=rr,
  date='''+dates+''',
  expver=prod,
  levtype='''+levtype+''',
  origin='''+origin+''',
  param='''+param+''',
  stream=oper,
  time=0/to/21/by/3,
  step=0,
  type=an
EOF'''
    else:
        script = '''
    mars << EOF
retrieve,
  class=rr,
  date='''+dates+''',
  expver=prod,
  levtype='''+levtype+''',
  level='''+level+''',
  origin='''+origin+''',
  param='''+param+''',
  step='''+step_fc+''',
  stream=oper,
  time=0/to/21/by/3,
  type=fc,
  target="'''+output+'''"
retrieve,
  class=rr,
  date='''+dates+''',
  expver=prod,
  level='''+level+''',
  levtype='''+levtype+''',
  origin='''+origin+''',
  param='''+param+''',
  stream=oper,
  time=0/to/21/by/3,
  step=0,
  type=an
EOF'''
    with open(mars_script,"w") as f:
        f.write(script)
    cmd = "bash "+mars_script + " > " +mars_script.replace(".sh",".log")
    try:
        ret=subprocess.check_output(cmd,shell=True)
        mars_pull_done = True
    except subprocess.CalledProcessError as err:
        print(f"Error in mars call: {err}")
        print(f"{cmd} failed")
        mars_pull_done = False
        sys.exit(1)
    if mars_pull_done:    
        #do the change in the grib file, delete the temporary file
        cmd = "grib_set -s type=fc "+output+" "+output.replace("tmp","mars")+"; rm "+output
        print(f"Doing now {cmd}")
        try:
            ret=subprocess.check_output(cmd,shell=True)
        except subprocess.CalledProcessError as err:
            print(f"Error grib_set call: {err}")
            print(f"{cmd} failed")
            sys.exit(1)


def write_retrieve_fc(dates,levtype,level,param,origin,output,mars_script):
    if levtype == "sfc":
        print("Surface level, forecast file")
        script = '''
    mars << EOF
retrieve,
class=rr,
date='''+dates+''',
expver=prod,
levtype='''+levtype+''',
origin='''+origin+''',
param='''+param+''',
step=1/2,
stream=oper,
time=0/to/21/by/3,
type=fc,
target="'''+output+'''"
EOF'''
    else:
        print(f"Other level type, forecast file: {levtype}")
        script = '''
    mars << EOF
retrieve,
class=rr,
date='''+dates+''',
expver=prod,
levtype='''+levtype+''',
level='''+level+''',
origin='''+origin+''',
param='''+param+''',
step=1/2,
stream=oper,
time=0/to/21/by/3,
type=fc,
target="'''+output+'''"
EOF'''
    with open(mars_script,"w") as f:
        f.write(script)
    cmd = "bash "+mars_script
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to subprocess {err}")
        print(f"{cmd} failed")
        sys.exit(1)
    
def write_retrieve_an(dates,levtype,level,param,origin,output,mars_script):
    if levtype == "sfc":
        print("Surface level, analysis file")
        script = '''
mars << EOF
retrieve,
class=rr,
date='''+dates+''',
expver=prod,
levtype='''+levtype+''',
origin='''+origin+''',
param='''+param+''',
stream=oper,
time=0/to/21/by/3,
step=0,
type=an,
target="'''+output+'''"
EOF'''
    else:
        print(f"Other type of level, analysis file: {levtype}")
        script = '''
mars << EOF
retrieve,
class=rr,
date='''+dates+''',
expver=prod,
level='''+level+''',
levtype='''+levtype+''',
origin='''+origin+''',
param='''+param+''',
stream=oper,
time=0/to/21/by/3,
step=0,
type=an,
target="'''+output+'''"
EOF'''
    with open(mars_script,"w") as f:
        f.write(script)
    cmd = "bash "+mars_script
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to subprocess {err}")
        print(f"{cmd} failed")
    
def mars_stage_an_fc(dates,levtype,level,param,origin,mars_script):
    """
    This function retrieves both an and fc files in one call
    """
    script = '''
    mars << EOF
stage,
  class=rr,
  date='''+dates+''',
  expver=prod,
  levtype='''+levtype+''',
  origin='''+origin+''',
  param='''+param+''',
  step=1/2,
  stream=oper,
  time=0/to/21/by/3,
  type=fc
stage,
  class=rr,
  date='''+dates+''',
  expver=prod,
  levtype='''+levtype+''',
  origin='''+origin+''',
  param='''+param+''',
  stream=oper,
  time=0/to/21/by/3,
  step=0,
  type=an
EOF'''
    with open(mars_script,"w") as f:
        f.write(script)
    cmd = "bash "+mars_script + " > " + mars_script.replace(".sh",".log")
    try:
        ret=subprocess.check_output(cmd,shell=True)
    except subprocess.CalledProcessError as err:
        print(f"Error in call to staging part in subprocess {err}")
        print(f"{cmd} failed")
        sys.exit(1)
    

if __name__=="__main__":
    import argparse
    from argparse import RawTextHelpFormatter
    parser = argparse.ArgumentParser(description='''
            Example usage: python3 parse_mars_params -print_table '''
            , formatter_class=argparse.ArgumentDefaultsHelpFormatter)

    parser.add_argument('-print_table',action='store_true') # set to false by default. If given, print params on screen
    parser.add_argument('-mars_stage',action='store_true') # set to false by default. If given, do the mars staging part
    parser.add_argument('-mars_retrieve',action='store_true') # set to false by default. If given, do the mars retrieval

    parser.add_argument('-params_list',metavar='The list of parameters in an ascii file',
                        type=str,
                        default="all_params.txt",
                        required=False)

    parser.add_argument('-year',metavar='The year to give to the mars command',
                        type=str,
                        default=None,
                        required=False)

    parser.add_argument('-month',metavar='The month for mars',
                        type=str,
                        default=None,
                        required=False)

    parser.add_argument('-days',metavar='The days (separated by dash, 1-2) for mars',
                        type=str,
                        default=None,
                        required=False)

    parser.add_argument('-origin',metavar='origin (no-ar-ce or no-ar-cw)',
                        type=str,
                        default=None,
                        required=False)

    parser.add_argument('-mars_script_path',metavar='Path for the mars script',
                        type=str,
                        default=None,
                        required=False)

    args = parser.parse_args()
    params_list = args.params_list
    print_table = args.print_table
    mars_retrieve = args.mars_retrieve
    mars_stage = args.mars_stage
    #Get the data from the list of params
    if print_table:
        df = read_params_list(params_list,print_table)
        #This just to save table to docx format
        df_to_doctable(df,"table_vars.docx")
        sys.exit(0)

    year = args.year
    month = args.month
    origin = args.origin
    mars_script_path = args.mars_script_path
    if year is None or month is None or args.days is None:
        print("Please provide args for year,month,day(s),origin and mars_script_path)")
        sys.exit(1)
    day1 = args.days.split("-")[0]
    day2 = args.days.split("-")[1]
    df = read_params_list(params_list,print_table)
    dates=f'{year}-{month}-{day1}/to/{year}-{month}-{day2}'
    #in case output directories do not exist
    scrpath = os.path.join(mars_script_path,"scr")
    if not os.path.isdir(scrpath):
        print(f"Creating script path: {scrpath}")
        os.makedirs(scrpath)
    
    #This version extracts fc and an separately
    #for k,params in enumerate(df["params"]):
    #    for param in params.split("/"):
    #        out_type = df["type"].values[k]
    #        levtype = df["leveltype"].values[k]
    #        level = df["levellist"].values[k]
    #        #this is the output from the mars call. Writing it in separate directories
    #        mars_script = os.path.join(mars_script_path,"scr","-".join(["mars_call",out_type,param,levtype,year+month+day1,year+month+day2])+".sh")
    #        print(f"Doing type param level leveltype: {out_type} {param} {level} {levtype}")
    #        print(f"mars script: {mars_script}")
    #        if out_type == "an":
    #            output = os.path.join(mars_script_path,"analysis","_".join(["mars",out_type,param,levtype,origin,year+month+day1,year+month+day2])+".grb")
    #            write_retrieve_an(dates,levtype,level,param,origin,output,mars_script)
    #        if out_type == "fc":
    #            output = os.path.join(mars_script_path,"forecast","_".join(["mars",out_type,param,levtype,origin,year+month+day1,year+month+day2])+".grb")
    #            write_retrieve_fc(dates,levtype,level,param,origin,output,mars_script)

    if mars_retrieve:
        #this version puts both fc and an in same file
        #df_fc = df[df.type=="fc"] #sane number of lines for each but slightly different data
        #df_an = df[df.type=="fc"] 
        do_levels = ["hl","ml","pl","sfc"]
        total_params=0
        for levtype in do_levels:
            df_sel = df[df["leveltype"] == levtype]

            df_fc = df_sel[df_sel.type=="fc"]
            #note: although the listing specifies steps like step=1/12/15/18/2/21/24/27/3/30/4/5/6/9
            #this only works if I give step=1/2/3 max
            #step_fc = df_fc["step"].values[0]
            step_fc = "1/2" #1/2/3 does not always work!

            df_an = df_sel[df_sel.type=="an"]

            params_fc = df_fc["params"].values[0].split("/")
            params_an = df_an["params"].values[0].split("/")
            llist_fc = df_fc["levellist"].values[0].split("/")
            llist_an = df_an["levellist"].values[0].split("/")
            llist_fc.sort()
            llist_an.sort()
            #this was just to check number of levels. They are always the same
            #if llist_fc == llist_an:
            #    print(f"Sanity check: both an and fc have same number of levels in {levtype}")
            #else:
            #    print(f"WARNING: number of levels different for an and fc in {levtype}")
            #print(f"levels for an in {levtype}: {llist_an}")
            #print(f"levels for fc inf {levtype}: {llist_fc}")
            print(f"params for an in {levtype}: {params_an}")
            print(f"params for fc inf {levtype}: {params_fc}")
            #check if the two lists are the same:
            params_fc = [int(i) for i in params_fc]
            params_an = [int(i) for i in params_an]
            params_fc.sort()
            params_an.sort()
            if params_an == params_fc:
                print(f"Both fc and an parameters are the same for leveltype: {levtype}")
                print("Combining both calls for an and fc file in same script")
                total_params+=len(params_fc)
                for k,params in enumerate(df_sel["params"]):
                    for param in params.split("/"):
                        level = df_sel["levellist"].values[k]
                        #this is the output from the mars call. Writing it in separate directories
                        mars_script = os.path.join(mars_script_path,"scr","-".join(["mars_call_an-fc",param,levtype,year+month+day1,year+month+day2])+".sh")
                        #the name of this file is temporary, will change to mars_an_fc... after extraction
                        # from a grib_set operation in mars_retrieve_an_fc
                        tmp_grib_out = os.path.join(mars_script_path,"_".join(["tmp_an-fc",param,levtype,origin,year+month+day1,year+month+day2])+".grb")
                        print(f"Doing param-level-leveltype for an and fc: {param}-{level}-{levtype}")
                        mars_retrieve_an_fc(dates,levtype,level,param,step_fc,origin,tmp_grib_out,mars_script)
                print(f"Expect: {len(params_fc)} parameters in combined fc/an files")
            else:    
                print(f"fc and an parameters are not the same for leveltype: {levtype}")
                print(f"Length of params for fc: {len(params_fc)}")
                print(f"Length of params for an: {len(params_an)}")
                diff_params=list(set(params_fc) ^ set(params_an))
                diff_params.sort()
                common_params = list(set(params_fc)&set(params_an))
                common_params.sort()
                print("Different parameters")
                print(diff_params)
                print(f"Common parameters: {len(common_params)}")
                print(common_params)
                params_only_fc = [str(i) for i in diff_params if i in params_fc]
                params_only_an = [str(i) for i in diff_params if i in params_an]

                print(f"Expect: {len(params_only_fc)} parameters from fc files")
                print(f"Expect: {len(params_only_an)} parameters from an files")
                total_params+=len(params_only_fc)
                total_params+=len(params_only_an)
                print(f"Only in an: {params_only_an}")
                for k,params in enumerate(df_an["params"]):
                    for param in params.split("/"):
                        if param in params_only_an:
                            level = df_an["levellist"].values[k]
                            mars_script = os.path.join(mars_script_path,"scr","-".join(["mars_call_an",param,levtype,year+month+day1,year+month+day2])+".sh")
                            #in this case I do not name them tmp, since there will not be any grib_set after the extraction
                            grib_out = os.path.join(mars_script_path,"_".join(["mars_an",param,levtype,origin,year+month+day1,year+month+day2])+".grb")
                            print(f"Doing param-level-leveltype for fc only: {param}-{level}-{levtype}")
                            write_retrieve_an(dates,levtype,level,str(param),origin,grib_out,mars_script)

                print(f"Only in fc: {params_only_fc}")
                for k,params in enumerate(df_fc["params"]):
                    for param in params.split("/"):
                        if param in params_only_fc:
                            level = df_fc["levellist"].values[k]
                            mars_script = os.path.join(mars_script_path,"scr","-".join(["mars_call_fc",param,levtype,year+month+day1,year+month+day2])+".sh")
                            #in this case I do not name them tmp, since there will not be any grib_set after the extraction
                            grib_out = os.path.join(mars_script_path,"_".join(["mars_fc",param,levtype,origin,year+month+day1,year+month+day2])+".grb")
                            print(f"Doing param-level-leveltype for fc only: {param}-{level}-{levtype}")
                            write_retrieve_fc(dates,levtype,level,param,origin,grib_out,mars_script)

        print(f">>>> Total number of files produced: {total_params} <<<<<<")
        #for k,params in enumerate(df_sel["params"]):
        #    for param in params.split("/"):
        #        levtype = df["leveltype"].values[k]
        #        level = df["levellist"].values[k]
        #        #this is the output from the mars call. Writing it in separate directories
        #        mars_script = os.path.join(mars_script_path,"scr","-".join(["mars_call",param,levtype,year+month+day1,year+month+day2])+".sh")
        #        print(f"Doing param level leveltype: {param} {level} {levtype}")
        #        print(f"mars script: {mars_script}")
        #        output = os.path.join(mars_script_path,"_".join(["tmp",param,levtype,origin,year+month+day1,year+month+day2])+".grb")
        #        mars_retrieve_an_fc(dates,levtype,level,param,step,origin,output,mars_script)

    if mars_stage:
        #Index(['type', 'params', 'leveltype', 'levellist', 'step'], dtype='object')
        df_sel = df[df.type=="fc"]  #just selecing fc here, since it is almost the same for analysis
        for k,vals in enumerate(df_sel.values):
            levtype = vals[2]
            param = vals[1]
            level = vals[3]
            #levtype = "/".join([val for val in df_sel.leveltype.values[k]])
            #level = "/".join([val for val in df_sel.levellist.values[k]])
            mars_script = os.path.join(mars_script_path,"scr","-".join(["mars_stage",levtype,year+month+day1,year+month+day2])+".sh")
            mars_stage_an_fc(dates,levtype,level,param,origin,mars_script)
