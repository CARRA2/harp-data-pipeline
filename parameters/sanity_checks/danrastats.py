#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Module for handling the statistical calculations

The general recipe for this module:
1. Read DANRA data
2. Check if intermediate file exist, 
if not, make it, if yes, read it.
3. Calculate
4. save data to intermediate file
"""
import time
import datetime as dt
from typing import Union
#from dmit import ostools
import numpy as np
import danraio
import netCDF4 as nc
from danraio import netcdf
from collections import OrderedDict


def weighted_mean(m1, x1, m2, x2):
    """Calculate the weighted mean of two values"""
    return (m1*x1 + m2*x2)/(m1+m2)


def monthly_mean_full_day(dataset: nc.Dataset, danra_data: OrderedDict, parameter:str) -> tuple:
    """Calculate the monthly mean for the full day

    Parameters
    ----------
    dataset : nc.Dataset
        The dataset to update
    danra_data : OrderedDict
        The data to use for the calculation
    parameter : str
        The parameter to calculate the monthly mean for
    """

    #if not dataset.typeOfStatistics == 'monthly_mean_full_day':
    #    raise ValueError('Wrong dataset type')

    forecast_times = danra_data['values'].keys()
    latdim = dataset.dimensions['LAT'].size
    londim = dataset.dimensions['LON'].size
    values = np.zeros([len(forecast_times), latdim, londim], dtype=np.float32)

    i=0
    for forecast_time in forecast_times:
        values[i,:,:] = danra_data['values'][forecast_time]
        i+=1

    values_average = np.mean(values, axis=0)
    m2 = i


    if dataset.numberOfDatasetsUsed == 0: # If first dataset, dont bother to read values
        new_average = values_average
        new_number_of_datasets_used = m2
    else:
        # Read the old values first
        old_average = dataset[parameter.upper()][:,:]
        old_number_of_datasets_used = dataset.numberOfDatasetsUsed
        m1 = old_number_of_datasets_used

        new_average = weighted_mean(m1, old_average, m2, values_average)
        new_number_of_datasets_used = m1 + m2

    return new_average, new_number_of_datasets_used

    # # # # ALL THIS SHOULD BE DONE AFTER NEW DATA HAS BEEN RETURNED # # # #
    # First copy the dataset in memory to a writable dataset


    # if dataset.numberOfDatasetsUsed == 0: # If first dataset, dont bother to read values
    #     print('First dataset, fill with first values')
    #     values = danra_data['values']

    #     #toinclude = ['lat', 'lon', 'T2M']

    #     # dst = nc.Dataset("inmem.nc", "w", memory=1028, format='NETCDF4')

    #     # #with dataset as src, nc.Dataset("inmem.nc", "w", memory=1028, format='NETCDF4') as dst:
    #     # with dataset as src:
    #     #     # copy attributes
    #     #     for name in src.ncattrs():
    #     #         dst.setncattr(name, src.getncattr(name))
    #     #     # copy dimensions
    #     #     for name, dimension in src.dimensions.items():
    #     #         if dimension.isunlimited():
    #     #             dst.createDimension( name, None)
    #     #         else:
    #     #             dst.createDimension( name, len(dimension))
    #     #     # copy all file data for variables that are included in the toinclude list
    #     #     for name, variable in src.variables.items():
    #     #         if name in toinclude:
    #     #             x = dst.createVariable(name, variable.datatype, variable.dimensions)
    #     #             dst.variables[name][:] = src.variables[name][:]
            
    #     #     #dataset_copy = dst
    #     # print(dst)

    #     toinclude = ['lat', 'lon', 'T2M']
    #     dst = danraio.netcdf.copy_dataset(dataset, toinclude)

    #     print(danra_data.keys())
    # else: # Read the values from the dataset to update them
    #     print('Reading values from dataset and update')



    # t2m = dataset['T2M']
    # print(t2m)



    # if dataset.dimensions['TIME'].size == 0: # If the dataset is empty, it is the first time we are calculating this dataset
    #     # Create the dimensions
    #     spatial_shape = danra_data['lons'].shape
    #     print(danra_data['lons'].shape)

    #     f = dataset.createDimension('LAT', spatial_shape[1])
    #     print(dataset)
    #     # print(danra_data['lons'].shape)
        # print(danra_data['lats'].shape)
        # dataset.dimensions['LAT'].size = spatial_shape
        # print(dataset)
#         f.createDimension('lat',len(data['lat']))
#   f.createDimension('lon',len(data['lon']))
    #else: we should get number of datasets that has been used until now

#    return





