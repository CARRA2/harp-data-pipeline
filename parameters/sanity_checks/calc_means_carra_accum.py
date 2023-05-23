#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Module for handling the various DANRA-PP jobs
"""
import concurrent.futures
import threading
import time
#import datetime as dt
from datetime import datetime
import calendar
import random
import danrastats
import danraio
import os
from danraio import grib as grib
import numpy as np
import pandas as pd
import sys

#This is the t2m temperature
indicatorOfParameter=167 #note: this is really "param" when reading the grib2 file, but still calling it like in the grib1 format
levelType=103
level=2
timeRangeIndicator=0
date_str="20210101"
jason_data = "/ec/res4/scratch/nhd/CARRA/jason_data"

local_relative_gribfile = os.path.join(jason_data,"t2m-20210102.grib2")
gribReader = grib(local_relative_gribfile, indicatorOfParameter, levelType, level, timeRangeIndicator)
#    # 3. Read the data
data = gribReader.get_data()

def read_grib(date,param):
    #for tot prec I am reading these files
    #daily_sum_no-ar-cw_fc_sfc_20210101.grib
    if param == "t2m":
        local_relative_gribfile = os.path.join(jason_data,"t2m-"+date+".grib2")
    elif param == "TP":
        local_relative_gribfile = os.path.join(jason_data,"daily_sum_no-ar-cw_fc_sfc_"+date+".grib")    
    gribReader = grib(local_relative_gribfile, indicatorOfParameter, levelType, level, timeRangeIndicator)
    data = gribReader.get_data()
    return data


# All of this is to create the damn output file

#danra_data = danraio.retrieve_grib_data(filename, parameter, date)
parameter="t2m"
#create the nc file to dump dthe data
intermediate_file=os.path.join(jason_data,"t2m.nc")
uses3=False
stattype = "monthly_mean_full_day"
date = datetime.strptime(date_str,"%Y%m%d")
if not os.path.isfile(intermediate_file):
    dataset = danraio.netcdf.create_new_intermediate_file(intermediate_file, parameter, date, uses3, data, stattype)
#dataset, intermediate_file = danraio.retrieve_intermediate_dataset(stattype, parameter, date, jason_data, uses3)
from danraio import netcdf as netcdf

# I am only using this to get the lat and lon dimensions
dataset = netcdf.read_from_file(intermediate_file)
latdim = dataset.dimensions['LAT'].size
londim = dataset.dimensions['LON'].size

def daily_avg(data,latdim,londim):
    forecast_times = data['values'].keys()
    values = np.zeros([len(forecast_times), latdim, londim], dtype=np.float32)
    i=0
    for forecast_time in forecast_times:
        values[i,:,:] = data['values'][forecast_time]
        i+=1
    values_average = np.mean(values, axis=0)
    return values_average

#name of the output variable
output_var = "T2M"

indicatorOfParameter=228228 #note: this is really "param" when reading the grib2 file, but still calling it like in the grib1 format
levelType=1
level=0
timeRangeIndicator=0
#this is where I got the total precipitation data
jason_data = "/ec/res4/scratch/nhd/mars-pull/backlog/no-ar-cw/2021/02"
parameter="TP"
output_var = "TP"

year=2021 #doing month of february below
import netCDF4 as nc
for month in [str(i).zfill(2) for i in range(2,3)]:
    ndays=calendar.monthrange(year, int(month))[1]
    dates = pd.date_range(start = "-".join([str(year),month,"01"]),end="-".join([str(year),month,str(ndays)]), freq='D')
    i=0
    values_month = np.zeros([ndays, latdim, londim], dtype=np.float32)
    for d in dates:
        print(f"Reading {d}")
        date_str = d.strftime("%Y%m%d") 
        data = read_grib(date_str,parameter)
        day_avg = daily_avg(data,latdim,londim)
        values_month[i,:,:] = day_avg
        i+=1

    avg_month = np.mean(values_month, axis=0)
    intermediate_file=os.path.join(jason_data,"-".join([parameter,"jason",month,str(year)])+".nc")
    if not os.path.isfile(intermediate_file):
        date = dates.values[0]
        #data = avg_month
        dataset = danraio.netcdf.create_new_intermediate_file(intermediate_file, parameter, date, False, data, stattype)
    #dataset = netcdf.read_from_file(intermediate_file)
    #dataset = nc.Dataset(intermediate_file, mode="r+")

    #dataset.variables["T2M"]=avg_month
    #dataset.close(); print('Dataset is closed!')
    print(intermediate_file)
    import xarray as xr
    ds=xr.open_dataset(intermediate_file)
    print(ds.keys())
    ds[output_var][:,:] = avg_month
    final_file = os.path.join(jason_data,"-".join([parameter,"alt",month,str(year)])+".nc")
    ds.to_netcdf(final_file) #'modified_test.nc')

        #import pdb
        #pdb.set_trace()
    #ncd = nc.Dataset(tmp_file, mode="r")

