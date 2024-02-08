import pandas as pd
from io import StringIO
import sys
import os
param_incomplete = False
time_incomplete = False

"""
step      time
   1  00:00:00
   2  00:00:00
   3  00:00:00
   4  00:00:00
   5  00:00:00
   6  00:00:00
   9  00:00:00
  12  00:00:00
  15  00:00:00
  18  00:00:00
  21  00:00:00
  24  00:00:00
  27  00:00:00
  30  00:00:00
   1  03:00:00
   2  03:00:00
   3  03:00:00
   1  06:00:00
   2  06:00:00
   3  06:00:00
   1  09:00:00
   2  09:00:00
   3  09:00:00
   1  12:00:00
   2  12:00:00
   3  12:00:00
   4  12:00:00
   5  12:00:00
   6  12:00:00
   9  12:00:00
  12  12:00:00
  15  12:00:00
  18  12:00:00
  21  12:00:00
  24  12:00:00
  27  12:00:00
  30  12:00:00
   1  15:00:00
   2  15:00:00
   3  15:00:00
   1  18:00:00
   2  18:00:00
   3  18:00:00
   1  21:00:00
   2  21:00:00
   3  21:00:00

"""

MAINSTEPS=14
MIDSTEPS=3
MAINCYCLES=2
MIDCYCLES=6
ntime_expected = {"an": 8, "fc":(MAINSTEPS*MAINCYCLES + MIDSTEPS*MIDCYCLES)}
nlevel = {"hl":11,"ml":65,"pl":23,"sol":2,"sfc":1}

# Read the text from a file
file_path = sys.argv[1] #"/ec/res4/scratch/nhd/CARRA/no-ar-ce/missing_an_20150811_sfc.txt"
dir_path = os.path.split(file_path)[0]
with open(file_path, 'r') as file:
    text = file.read()

if "an" in file_path: 
    ftype = "an"
    times_expected = [str(i).zfill(2)+":00:00" for i in range(0,22,3)]
else:
    ftype = "fc"
    steps_fc = [1, 2, 3, 4, 5, 6, 9, 12, 15, 18, 21, 24, 27, 30, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 4, 5, 6, 9, 12, 15, 18, 21, 24, 27, 30, 1, 2, 3, 1, 2, 3, 1, 2, 3]
    times_fc = ['00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '03:00:00', '03:00:00', '03:00:00', '06:00:00', '06:00:00', '06:00:00', '09:00:00', '09:00:00', '09:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '12:00:00', '15:00:00', '15:00:00', '15:00:00', '18:00:00', '18:00:00', '18:00:00', '21:00:00', '21:00:00', '21:00:00']
    steps_times_expected = pd.DataFrame({"step":steps_fc,"time":times_fc})
if any(x in file_path for x in ['acc','ins']):
    ltype = "sfc"
else:
    ltype = os.path.split(file_path)[-1].split("_")[-1].replace(".txt","")
date_file = os.path.split(file_path)[-1].split("_")[2]

# Identify starting and ending points of the relevant text
start_marker = "date   "
#if "sfc" in file_path:
#    start_marker = "date       file length  missing offset     param  time"
#else:
#    start_marker = "date       file length levelist missing offset    param  time"

end_marker = "Grand Total:"

# Find the starting and ending indices
start_index = text.find(start_marker)
end_index = text.find(end_marker)

# Extract the relevant text chunk
relevant_text = text[start_index:end_index].strip()

# Convert the extracted text into a pandas DataFrame
# Using StringIO to treat the string as a file
try:
    df = pd.read_csv(StringIO(relevant_text), delimiter=r"\s+")
except:
    print("###############################################")
    print("COMPLETE ABSENCE OF DATA FOR THIS DATE AND PARAMETERS")
    print("###############################################")
    #print(f"{file_path} probably does not have any data and all variables are missing for this day")
    start_marker = "list" #"package eccodes version"
    end_marker = "Processing request 1"
    start_index = text.find(start_marker)
    end_index = text.find(end_marker)
    relevant_text = text[start_index:end_index].strip()
    lines = relevant_text.split('\n')
    for element in lines:
        if "mars" in element:
            lines.remove(element)
    lines = [line for line in lines if line.strip()]
    lines.append(f"OUTPUT = COST")
    lines[-2] = lines[-2]+","
    modified_text = '\n'.join(lines)
    print(modified_text)
    print("###############################################")
    if not os.path.isdir(os.path.join(dir_path,"mars_calls")):
        os.makedirs(os.path.join(dir_path,"mars_calls"))
    fout = "_".join(["all",ftype,ltype,date_file])
    fout = os.path.join(dir_path,"mars_calls",fout)
    with open(fout, 'w') as f:
        f.write(relevant_text)
    sys.exit(0)

# Print the DataFrame
#print(df)

#This is the number of expected parameters
param_counts = df['param'].value_counts()
found_params = param_counts.index.to_list()

        

# Open the file and search for the line containing "PARAM ="
with open(file_path, 'r') as file:
    for line in file:
        if "PARAM      = " in line:
            # Extract the string of numbers on the right side of "="
            param_values_str = line.split('=')[1].strip().replace(",","")
            # Split the string into a list of integers
            expected_params = [int(value) for value in param_values_str.split('/')]

set1 = set(expected_params)
set2 = set(found_params)
missing_params = (set1 - set2)
if len(missing_params) != 0:
    print("Missing parameters") # this is usually one!
    print(missing_params)
    param_incomplete = True

# For each paramezer there must be certain number of times repeated
if ftype == "an":
    for param in found_params:
        tot_param = df[df["param"] == param]
        if tot_param.shape[0] != ntime_expected[ftype]*nlevel[ltype]:
            #print(tot_param)
            times_found = [t for t in tot_param.time]
            set1 = set(times_expected)
            set2 = set(times_found)
            missing_times = (set1-set2)
            str_missing_times = "/".join([str(i) for i in missing_times])
            print(f"Missing in an file {ltype} for {date_file}")
            #print(f"PARAM = {param},")
            #print(f"DATE = {date_file},")
            print(f"TIME = {str_missing_times},")
            #print(f"LEVTYPE = {ltype}")
            time_incomplete = True
            missing_param_time = param
else:
    for param in found_params:
        tot_param = df[df["param"] == param]
        # Merge the DataFrames based on common columns
        merged_df = pd.merge(steps_times_expected, tot_param, on=['step', 'time'], how='outer', indicator=True)
        # Filter out the rows where the values are different
        different_rows = merged_df[merged_df['_merge'] != 'both']
        if not different_rows.empty:
            print(f"PARAM = {param} in level {ltype} for {date_file} is missing")
            print(f"DATE = {date_file}")
            str_missing_times = "/".join([str(i) for i in different_rows["time"].unique()])
            str_missing_steps = "/".join([str(i) for i in different_rows["step"].unique()])
            print(f"TIME: {str_missing_times},")
            print(f"STEP: {str_missing_steps},")
            #print(different_rows[["step","time"]])
            time_incomplete = True
            missing_param_time = param
           
# The part below prints the mars calls

if param_incomplete and not time_incomplete:
    start_marker = "list"
    end_marker = "Processing request 1"
    start_index = text.find(start_marker)
    end_index = text.find(end_marker)
    relevant_text = text[start_index:end_index].strip()
    lines = relevant_text.split('\n')
    new_value = "/".join([str(i) for i in list(missing_params)])
    for i, line in enumerate(lines):
        if line.strip().startswith('PARAM'):
            # Extract the current PARAM value
            current_param_value = line.split('=')[1].strip()
            
            # Replace the current PARAM value with the new value
            new_line = line.replace(current_param_value, new_value)
            
            # Update the line in the list of lines
            lines[i] = f"PARAM   = {new_value},"#
    for element in lines:
        if "mars" in element:
            lines.remove(element)
    lines = [line for line in lines if line.strip()]
    modified_text = '\n'.join(lines)
    if not os.path.isdir(os.path.join(dir_path,"mars_calls")):
        os.makedirs(os.path.join(dir_path,"mars_calls"))
    fout = "_".join([new_value,ftype,ltype,date_file])
    fout = os.path.join(dir_path,"mars_calls",fout)
    with open(fout, 'w') as f:
        f.write(modified_text)
    sys.exit(0)

if time_incomplete and ftype == "an":
    start_marker = "list"
    end_marker = "Processing request 1"
    start_index = text.find(start_marker)
    end_index = text.find(end_marker)
    relevant_text = text[start_index:end_index].strip()
    lines = relevant_text.split('\n')
    new_value = str(missing_param_time)
    # Iterate through the lines to find and replace the PARAM line
    for i, line in enumerate(lines):
        if line.strip().startswith('PARAM'):
            # Extract the current PARAM value
            current_param_value = line.split('=')[1].strip()
            
            # Replace the current PARAM value with the new value
            new_line = line.replace(current_param_value, new_value)
            
            # Update the line in the list of lines
            lines[i] = f"PARAM   = {new_value},"#
    string_times="/".join([str(i) for i in list(missing_times)])
    lines.append(f"TIME = {string_times},")
    lines.append(f"OUTPUT = COST")
    # Join the lines back together
    for element in lines:
        if "mars" in element:
            lines.remove(element)
    lines = [line for line in lines if line.strip()]
    lines[-3] = lines[-3]+","
    modified_text = '\n'.join(lines)
    if not os.path.isdir(os.path.join(dir_path,"mars_calls")):
        os.makedirs(os.path.join(dir_path,"mars_calls"))
    fout = "_".join([new_value,ftype,ltype,date_file])
    fout = os.path.join(dir_path,"mars_calls",fout)
    with open(fout, 'w') as f:
        f.write(modified_text)
    #print(modified_text)
    sys.exit(0)

if time_incomplete and ftype == "fc":
    start_marker = "list"
    end_marker = "Processing request 1"
    start_index = text.find(start_marker)
    end_index = text.find(end_marker)
    relevant_text = text[start_index:end_index].strip()
    lines = relevant_text.split('\n')
    new_value = str(missing_param_time)
    # Iterate through the lines to find and replace the PARAM line
    for i, line in enumerate(lines):
        if line.strip().startswith('PARAM'):
            # Extract the current PARAM value
            current_param_value = line.split('=')[1].strip()
            
            # Replace the current PARAM value with the new value
            new_line = line.replace(current_param_value, new_value)
            
            # Update the line in the list of lines
            lines[i] = f"PARAM   = {new_value},"#
    lines.append(f"TIME = {str_missing_times},")
    lines.append(f"STEPS = {str_missing_steps},")
    lines.append(f"OUTPUT = COST")
    # Join the lines back together
    for element in lines:
        if "mars" in element:
            lines.remove(element)
    lines = [line for line in lines if line.strip()]
    lines[-4] = lines[-4]+","
    modified_text = '\n'.join(lines)
    if not os.path.isdir(os.path.join(dir_path,"mars_calls")):
        os.makedirs(os.path.join(dir_path,"mars_calls"))
    fout = "_".join([new_value,ftype,ltype,date_file])
    fout = os.path.join(dir_path,"mars_calls",fout)
    with open(fout, 'w') as f:
        f.write(modified_text)
    sys.exit(0)
