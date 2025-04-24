# Quick and dirty script to read the data for all days
# and select the min and max

import sys
import re
import eccodes as ecc
import numpy as np
import calendar
import os

if len(sys.argv) < 4:
    print("Please provide input,output file and parameter code")
    sys.exit(1)
else:
    infile = sys.argv[1]
    outfile = sys.argv[2]
    param_code = int(sys.argv[3])
    origin = sys.argv[4]

domain={"no-ar-ce": {"Nx": 789,"Ny" : 989}, "no-ar-cw":{"Nx": 1069,"Ny" : 1269}}


print(f"input: {infile}")
print(f"output: {outfile}")
print(f"parameter code: {param_code}")
print(f"Domain: {origin}")

extract_date = os.path.split(infile)[-1].split("_")[-1].replace(".grib2","")
max_params=[201,260646,260647] #the rest are min
ikey = "param"
gfile = open(infile)

values={}
latdim=domain[origin]["Ny"]
londim=domain[origin]["Nx"]
print(f"lat and lon dimensions {latdim}, {londim}")
nhours=8
# packing all values here (8 hours, latdim*londim)
values = np.zeros([nhours, latdim*londim], dtype=np.float32)
i=0
while True:
    msg = ecc.codes_grib_new_from_file(gfile)
    if msg is None:
        break
    #print(msg['param'])
    key = ecc.codes_get_long(msg, ikey)
    time = ecc.codes_get_long(msg, "time")
    date = ecc.codes_get_long(msg, "date")
    if (key == param_code):
        print(f"Found key and input for {time} and {date}" )
        values[i,:] = ecc.codes_get_values(msg)
        i+=1
gfile.close()
if param_code in max_params:
    print(f"Calculating the maximum daily value for {param_code}")
    month_value = np.max(values, axis=0)
else:
    print(f"Calculating the minimum daily value for {param_code}")
    month_value = np.min(values, axis=0)

#clone one message, replace values later and keep everything else the same
gfile = open(infile)
while True:
    msg_clone = ecc.codes_grib_new_from_file(gfile)
    #print(msg_clone)
    if msg_clone is None: break
    key = ecc.codes_get_long(msg_clone, ikey)
    date = ecc.codes_get_long(msg_clone, "date")
    if (key == param_code) and (date == int(extract_date)):
        print(f"Found key for cloning the output" )
        msg2 = ecc.codes_clone(msg_clone)
        break
gfile.close()


with open(outfile,'wb') as test:
    ecc.codes_set_values(msg2, month_value)
    ecc.codes_write(msg2, test)


