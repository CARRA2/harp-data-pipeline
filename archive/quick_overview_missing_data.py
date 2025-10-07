import os
import sys
import pandas as pd
from collections import OrderedDict
data = OrderedDict()
east_path = "/ec/res4/scratch/nhd/CARRA/no-ar-ce/mars_calls"
west_path = "/ec/res4/scratch/nhd/CARRA/no-ar-cw/mars_calls"

def get_param_list(f):
    # Open the file and search for the line containing "PARAM ="
    # example PARAM      = 260015/78/79/260648,
    with open(f, 'r') as file:
        for line in file:
            if "PARAM      = " in line:
                # Extract the string of numbers on the right side of "="
                param_values_str = line.split('=')[1].strip().replace(",","")
    return param_values_str

all_files=os.listdir(east_path)

for ke in ["param","ftype","ltype","year","month","day"]:
    data[ke] =[]
for f in sorted(all_files):
    param,ftype,ltype,date = f.split("_")
    if param == "all":
        param = get_param_list(os.path.join(east_path,f))       
    data["param"].append(param)
    data["ftype"].append(ftype)
    data["ltype"].append(ltype)
    data["year"].append(date[0:4])
    data["month"].append(date[4:6])
    data["day"].append(date[6:8])
df_east = pd.DataFrame(data)
df_east.sort_values(by="year",inplace=True)
print("EAST")
print(df_east.to_markdown(index=False))

out="/ec/res4/scratch/nhd/CARRA/missing_east.xlsx"
df_east.to_excel(out,index=False)

#-------------

all_files=os.listdir(west_path)
for ke in ["param","ftype","ltype","year","month","day"]:
    data[ke] =[]
for f in sorted(all_files):
    param,ftype,ltype,date = f.split("_")
    if param == "all":
        param = get_param_list(os.path.join(west_path,f))       
    data["param"].append(param)
    data["ftype"].append(ftype)
    data["ltype"].append(ltype)
    data["year"].append(date[0:4])
    data["month"].append(date[4:6])
    data["day"].append(date[6:8])
df_west = pd.DataFrame(data)
df_west.sort_values(by="year",inplace=True)
print("WEST")
print(df_west.to_markdown(index=False))

out="/ec/res4/scratch/nhd/CARRA/missing_west.xlsx"
df_west.to_excel(out,index=False)
