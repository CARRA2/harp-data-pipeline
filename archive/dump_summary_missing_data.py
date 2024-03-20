import os
import sys
import pandas as pd
from collections import OrderedDict
import argparse

def get_param_list(f):
    # Open the file and search for the line containing "PARAM ="
    # example PARAM      = 260015/78/79/260648,
    with open(f, 'r') as file:
        for line in file:
            if "PARAM      = " in line:
                # Extract the string of numbers on the right side of "="
                param_values_str = line.split('=')[1].strip().replace(",","")
    return param_values_str

def process_path(path):
    data = OrderedDict()
    all_files = os.listdir(path)
    
    for ke in ["param","ftype","ltype","year","month","day"]:
        data[ke] =[]
        
    for f in sorted(all_files):

        #this works for numbers:
        split_file_name = f.split("_")
        
        #if len(split_file_name) > 4:
        #    import pdb 
        #    pdb.set_trace()
        #else:
        if split_file_name[0] == "all":
            param = get_param_list(os.path.join(path,f))
            rem_list = [i for i in split_file_name if i not in param.split("_")]
            ftype,ltype,date = rem_list[1:]#.split("_")
        else:
            param = "/".join([f for f in split_file_name if f.isdigit() and len(f) != 8])
            rem_list = [i for i in split_file_name if i not in param.split("/")]
            ftype,ltype,date = rem_list
        data["param"].append(param)
        data["ftype"].append(ftype)
        data["ltype"].append(ltype)
        data["year"].append(date[0:4])
        data["month"].append(date[4:6])
        data["day"].append(date[6:8])
    
    df = pd.DataFrame(data)
    df.sort_values(by="year", inplace=True)
    return df

def main():
    parser = argparse.ArgumentParser(description="Process files in specified paths")
    #specify directories where the mars calls are
    parser.add_argument("--east_path", type=str, help="Path for east files")
    parser.add_argument("--west_path", type=str, help="Path for west files")
    args = parser.parse_args()
    
    if args.east_path:
        df_east = process_path(args.east_path)
        print("EAST")
        print(df_east.to_markdown(index=False))
        out = "/ec/res4/scratch/nhd/CARRA/missing_east.xlsx"
        df_east.to_excel(out, index=False)
    
    if args.west_path:
        df_west = process_path(args.west_path)
        print("WEST")
        print(df_west.to_markdown(index=False))
        out = "/ec/res4/scratch/nhd/CARRA/missing_west.xlsx"
        df_west.to_excel(out, index=False)

if __name__ == "__main__":
    main()

