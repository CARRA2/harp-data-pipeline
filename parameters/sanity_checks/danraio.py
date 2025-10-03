#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Module for handling IO
"""
import sys
import os
import datetime as dt
import eccodes as ec
import netCDF4 as nc
import numpy as np
import threading
import subprocess
from dmit import ostools, dmitio
from typing import Union
from collections import OrderedDict

import eccodes as ecc
import numpy.ma as ma
from datetime import datetime
#import cartopy.crs as ccrs
from io import BytesIO
import fileutil

class grib:
    """
    Class to read grib files. Using eccodes (must be at least 2.21)
    Archived files template:

    DKREA_PRODYEAR_YYYY_MM_DD_[indicatorOfParameter:i]_[levelType:i]_[level:i]_[timeRangeIndicator:i]_FC33hr/FC3hr/ANALYSIS

    DKREA_WARMYEAR_YYYY_MM_DD_[indicatorOfParameter:i]_[levelType:i]_[level:i]_[timeRangeIndicator:i]_FC33hr/FC3hr/ANALYSIS


    Parameters
    ----------
    gribfile : str
        Path to the DANRA grib file to be used

    indicatorOfParameter : int
        indicator of the parameter to be read (ie, 11 for t2m, etc)

    levelType : int
        type of level (100 for pressure levels, 105 for surface)
        I define a dictionary below, since the gribcodes are printed as strings. Not sure how to change that

    level : int
        The level I want to read

    timeRangeIndicator: int
        Indicator of time range. Usually set to 0

    """
    def __init__(self, gribfile:str, indicatorOfParameter:int, levelType:int, level:int, timeRangeIndicator:int) -> None:
        level_types = {100:"pl", 105:"sfc",103:"sfc",1:"sfc"} # not sure how write these as integer in grib messages
        self.engine='eccodes' #maybe add pygrib later as a backup
        self.gribfile = gribfile
        self.indicatorOfParameter = indicatorOfParameter
        self.level = level
        self.levelType = level_types[levelType]
        self.timeRangeIndicator = timeRangeIndicator


    def check_codes(self) -> None:
        """
        Loop through all codes. This is just to do a quick check
        """
        f = open(self.gribfile)
        while 1:
            gid = ecc.codes_grib_new_from_file(f)
            if gid is None:
                break
            keys = ('name', 'shortName', 'levelType','level','timeRangeIndicator')
            #check_key =  ecc.codes_get(gid, "name")
            for key in keys:
                #string format
                #print(f'(key, code): ({key},{ecc.codes_get(gid, key)})')
                #int format
                print(f'int format (key,code) {key},{ecc.codes_get(gid, key,ktype=int)}')


    def get_dims(self) -> tuple:
        """
        Get the grid dimensions
        """
        with open(self.gribfile) as f:
            while 1:
                gid = ecc.codes_grib_new_from_file(f)
                if gid is None:
                    break
                Nx = ecc.codes_get(gid, "Nx")
                Ny = ecc.codes_get(gid, "Ny")
                #print(f"Nx: {Nx}")
                #print(f"Ny: {Ny}")
        return Nx, Ny


    def get_data(self) -> OrderedDict:
        """
        Read the data for all times, return  as an ordered dict

        The ordered dict contains:

        values: an ordered dict with the values for each time in an ordered dict
                The elements of the ordered dict are integers representing
                the lead times: 0,300,600,900, etc
        date: the current date in the file
        lats: numpy array with the latitudes  of the domain
        lons: numpy array with the longitudes of the domain
        fctstep: the forecast step
        grid: the type of grid (usually lambert)
        param: the name of the parameter (parameterName)

        """
        data = OrderedDict()
        data["values"] = OrderedDict()
        print(self.gribfile)
        with ecc.GribFile(self.gribfile) as g:
            #for i in range(len(g)):    
            #    msg = ecc.GribMessage(g)
            for msg in g:
                #print(msg['param'])
                #print(msg['level'])
                #print(msg['levelType'])
                if msg['param'] == self.indicatorOfParameter and msg['level'] == self.level and msg['levelType'] == self.levelType and msg["timeRangeIndicator"] == self.timeRangeIndicator:
                    #print(msg['time'])
                    #data[msg["time"]]=msg["values"] #ORIG
                    nx,ny = self.get_dims()
                    #data[msg["time"]]=ma.masked_values(msg["values"].reshape((ny,nx)),msg['missingValue'])
                    date = msg['date']
                    hour = msg['hour']
                    fcstep = msg['step']
                    lons = msg['longitudes'].reshape((ny,nx))
                    lats = msg['latitudes'].reshape((ny,nx))
                    dt = datetime.strptime(str(date)+str(hour),"%Y%m%d%H")
                    data["values"][dt]=ma.masked_values(msg["values"].reshape((ny,nx)),msg['missingValue'])
                    #proj = ccrs.PlateCarree()
                    #data["validtime"] = dt
                    data["lons"] = lons
                    data["lats"] = lats
                    data["fcstep"] = fcstep
                    data["grid"] = msg["gridType"]
                    #'proj':proj,# should I include projection?
                    #data["param"] = msg["parameterName"]
                    #data = msg.get("values")
                    #print(msg.size())
                    data["param"] = msg["param"]
                    data["level"] = msg["level"]
                    data["levelType"] = msg["levelType"]
        return data


    def get_mval(self):
        """
        returns the missing value
        """
        with ecc.GribFile(self.gribfile) as g:
            for msg in g:
                return msg.get("missingValue")


    def get_times(self) -> list:
        """
        returns all times in the file
        """
        times = []
        with ecc.GribFile(self.gribfile) as g:
            for msg in g:
                times.append(msg["time"])
        return times


lock = threading.Lock()

class netcdf:

    def __init__(self) -> None:
        super().__init__()
        return


    @staticmethod
    def read_from_bytes(bytesobject) -> nc.Dataset:
        """Reads a netcdf file from a bytes object."""

        b = bytesobject.getvalue()
        with lock:
            ncd = nc.Dataset("inmem.nc", mode="r", memory=b, diskless=True, persistent=False)

        return ncd


    @staticmethod
    def read_from_file(tmp_file:str) -> nc.Dataset:
        """Read in netCDF4.Dataset from file on disk

        Parameters
        ----------
        tmp_file : str
            Path to netcdf file

        Returns
        -------
        nc.Dataset
            Dataset of the local file
        """
        ncd = nc.Dataset(tmp_file, mode="r")
        return ncd

    
    @staticmethod
    def update_dataset(filename:str, dataset: nc.Dataset, parameter:str, new_data:np.ndarray, 
                       new_num:int, intermediate_file:str, uses3:bool, 
                       stattype:str, date:dt.datetime) -> None:
        """[summary]

        Parameters
        ----------
        filename : str
            Path to tarball that was worked on
        dataset : nc.Dataset
            Dataset to update
        parameter : str
            Which parameter are we working with?
        new_data : np.ndarray
            New data to place in file
        new_num : int
            New number of datasets for the new statistics
        intermediate_file : str
            Path to the file to overwrite
        uses3 : bool
            Whether to use local disk or S3 (diskless)
        stattype : str
            What type of statistics are we doing?
        date : dt.datetime
            Date of the data
        """

        toinclude = ['lat', 'lon', parameter.upper()]

        dataset_copy  = netcdf.copy_dataset(dataset, toinclude, intermediate_file, uses3)

        dataset_copy.numberOfDatasetsUsed = new_num
        dataset_copy[parameter.upper()][:,:] = new_data

        print(dataset_copy.numberOfDatasetsUsed)

        if not uses3:
            print("Updating dataset")
            # The filename is hold within the dataset object, so when closing it will be written to file
            dataset_copy.close()

        else:
            print("Updating dataset")
            bytebuffer = dataset_copy.close()

            bytesobj = BytesIO(bytebuffer.tobytes())
    
            S3 = dmitio.s3(cert=False)
            s3_bucket = os.getenv('S3_BUCKET')
            S3.upload_object(s3_bucket, intermediate_file, bytesobj)

        # Update danra-fm
        print("Updating danra-fm")
        db_filename = filename.split('/')[-1]
        fileutil.update_files_processed(db_filename, parameter, stattype, date)

        return


    @staticmethod
    def copy_dataset(dataset: nc.Dataset, toinclude:list, intermediate_file:str, uses3:bool) -> nc.Dataset:

        if uses3:
            dst = nc.Dataset("inmem.nc", "w", memory=1028, format='NETCDF4')
        else:
            dst = nc.Dataset(intermediate_file, "w", format='NETCDF4')

        #with dataset as src, nc.Dataset("inmem.nc", "w", memory=1028, format='NETCDF4') as dst:
        with dataset as src:
            # copy attributes
            for name in src.ncattrs():
                dst.setncattr(name, src.getncattr(name))
            # copy dimensions
            for name, dimension in src.dimensions.items():
                if dimension.isunlimited():
                    dst.createDimension( name, None)
                else:
                    dst.createDimension( name, len(dimension))
            # copy all file data for variables that are included in the toinclude list
            for name, variable in src.variables.items():
                if name in toinclude:
                    x = dst.createVariable(name, variable.datatype, variable.dimensions)
                    dst.variables[name][:] = src.variables[name][:]

        return dst


    @staticmethod
    def create_new_intermediate_file(tmp_file:str, parameter:str, 
                                     date:dt.datetime, uses3:bool, 
                                     danra_data:OrderedDict,
                                     stattype:str) -> None:
        """Creates an netcdf file to be filled with statistics as we go.

        Parameters
        ----------
        tmp_file : str
            Path to the intermediate NetCDF file with statistics about the parameter
        parameter : str
            Parameter for the new file
        date : dt.datetime
            date on which the input is valid on
        uses3 : bool
            Whether to use local disk or S3 (diskless)
        danra_data : OrderedDict
            OrderedDict with the data to be written to the file
        stattype : str
            Type of statistics to be written to the file
        """
        print(f"Creating new intermediate file: {tmp_file}")
        print(stattype)

        if parameter=='t2m' and stattype == 'monthly_mean_full_day':
            description='Statistics for T2m'
            param = 'T2M'
            statattribute = stattype
        elif parameter=='TP' and stattype == 'monthly_mean_full_day':
            description='Statistics for total precipitation'
            param = 'TP'
            statattribute = stattype
        else:
            print("Parameter {} with stattype {} not supported".format(parameter,stattype))
            sys.exit(1)

        lat_dim = danra_data['lons'].shape[0]
        lon_dim = danra_data['lons'].shape[1]

        if not uses3:
            with lock:
                print('Created new intermediate file: {}'.format(tmp_file))
                f = nc.Dataset(tmp_file, 'w', format='NETCDF4')
                #f = nc.Dataset('test.nc','w', format='NETCDF4') # This only a workaround while testing!!!
                f.description = description

                timedim = f.createDimension("TIME", None)
                latdim = f.createDimension('LAT', lat_dim)
                londim = f.createDimension('LON', lon_dim)

                latvar = f.createVariable('lat', 'f4', ('LAT', 'LON'), fill_value=-9999.0)
                latvar.units = 'degrees_north'
                latvar.long_name = 'Latitude'
                latvar.standard_name = 'latitude'
                latvar.missing_value = -9999.0
                latvar[:,:] = danra_data['lats']

                lonvar = f.createVariable('lon', 'f4', ('LAT', 'LON'), fill_value=-9999.0)
                lonvar.units = 'degrees_east'
                lonvar.long_name = 'Longitude'
                lonvar.standard_name = 'longitude'
                lonvar.missing_value = -9999.0
                lonvar[:,:] = danra_data['lons']

                paramvar = f.createVariable(param, 'f4', ('LAT', 'LON'), fill_value=-9999.0)
                if param == 'T2M':
                    paramvar.units = 'K'
                    paramvar.long_name = 'Temperature 2 metre above ground'
                    paramvar.standard_name = 'air_temperature'
                elif param == 'TP':
                    paramvar.units = 'kg m**-2'
                    paramvar.long_name = 'Total precipitation'
                    paramvar.standard_name = 'total_precipitation'
                paramvar.missing_value = -9999.0
                paramvar.fill_value = -9999.0

                f.typeOfStatistics = statattribute
                f.numberOfDatasetsUsed = 0


                f.close()

        elif uses3:
            with lock:
                
                ncd = nc.Dataset("inmem.nc", "w", memory=1028, format='NETCDF4')

                timedim = ncd.createDimension("TIME", None)
                latdim = ncd.createDimension('LAT', lat_dim)
                londim = ncd.createDimension('LON', lon_dim)

                latvar = ncd.createVariable('lat', 'f4', ('LAT', 'LON'), fill_value=-9999.0)
                latvar.units = 'degrees_north'
                latvar.long_name = 'Latitude'
                latvar.standard_name = 'latitude'
                latvar.missing_value = -9999.0
                latvar[:,:] = danra_data['lats']

                lonvar = ncd.createVariable('lon', 'f4', ('LAT', 'LON'), fill_value=-9999.0)
                lonvar.units = 'degrees_east'
                lonvar.long_name = 'Longitude'
                lonvar.standard_name = 'longitude'
                lonvar.missing_value = -9999.0
                lonvar[:,:] = danra_data['lons']

                paramvar = ncd.createVariable(param, 'f4', ('LAT', 'LON'), fill_value=-9999.0)
                paramvar.units = 'K'
                paramvar.long_name = 'Temperature 2 metre above ground'
                paramvar.standard_name = 'air_temperature'
                paramvar.missing_value = -9999.0

                ncd.typeOfStatistics = statattribute
                ncd.numberOfDatasetsUsed = 0

                bytebuffer = ncd.close()

                bytesobj = BytesIO(bytebuffer.tobytes())
       
                S3 = dmitio.s3(cert=False)
                s3_bucket = os.getenv('S3_BUCKET')
                S3.upload_object(s3_bucket, tmp_file, bytesobj)


        return



def get_expected_gribfile(filename:str, parameter:str, date:dt.datetime) -> Union[str, None]:
    tarball_name = filename.split('/')[-1]
    #1995_02_19_FC33hr.tgz
    #DKREA_PRODYEAR_1995_02_19_11_105_2_0_FC33hr

    postfix = tarball_name.split('_')[-1].split('.')[0]

    if parameter == 't2m':
        parameter_number = '11'
        leveltype = '105'
        level = '2'
        accumulated = '0'

        gribfile = "DKREA_PRODYEAR_{}_{}_{}_{}_{}_{}".format(date.strftime('%Y_%m_%d'), 
                                                                      parameter_number, leveltype, 
                                                                      level, accumulated, postfix)
    else:
        gribfile = None

    return gribfile 



def mkdir(relative_path:str, return_abspath:bool=False) -> Union[str,None]:
    state = ostools.does_dir_exist(relative_path)
    if not state:
        os.mkdir(relative_path)

    if return_abspath:
        return os.path.abspath(relative_path)
    else:
        return None


def extract_gribfile_from_tarball(tarfile:str, target_directory:str, gribfile:str) -> None:
    cmd = 'tar --extract --keep-old-files --verbose --directory={} --file={} {}'.format(target_directory, tarfile, gribfile)
    p = subprocess.Popen(cmd ,shell=cmd)
    results, errors = p.communicate()

    local_file = '{}/{}'.format(target_directory, gribfile)

    if not ostools.does_file_exist(local_file):
        print('Could not extract gribfile {} from tarball {}\nIt does not exists.'.format(gribfile, tarfile))
        sys.exit(1)

    print("{} was extracted".format(local_file))
    
    return local_file


def does_s3_file_exist(s3_file:str) -> bool:
    """
    Check if a file exists on S3
    """
    S3 = dmitio.s3(cert=False)
    s3_bucket = os.getenv('S3_BUCKET')
    content = S3.list(s3_bucket, s3_file)

    if len(content) > 0:
        return True
    else:
        return False


def retrieve_s3_file(s3_file:str) -> None:
    """
    Retrieve a file from S3
    """
    bytesobj = BytesIO()

    S3 = dmitio.s3(cert=False)
    s3_bucket = os.getenv('S3_BUCKET')
    S3.download_object(s3_bucket, s3_file, bytesobj)
 
    return bytesobj


def retrieve_intermediate_dataset(stattype:str,
                          parameter:str, 
                          date:dt.datetime, 
                          path:str,
                          uses3:bool) -> tuple:
    """Retrieve intermediate dataset from S3 or local disk

    Parameters
    ----------
    stattype : str
        Type of statistic to calculate
    parameter : str
        Which parameter are we working with (eg. t2m) 
    date : dt.datetime
        Valid date (in daily resolution)
    path : str
        Path where intermediate files are located
    uses3 : bool
        Whether to use S3 or not

    Returns
    -------
    nc.Dataset
        Netcdf dataset containing the intermediate data
    """

    # 1. Read intermediate DANRA data
    # 1.1. Define the intermidiate file name

    if parameter == 't2m': parameter_name = 'T2M'

    if stattype == 'monthly_mean_full_day': stattype_name = 'monthly_mean_full_day'

    if not parameter in ['t2m'] or not stattype in ['monthly_mean_full_day']:
        print('{} not implemented for parameter: {}'.format(stattype_name, parameter), flush=True)
        sys.exit(1)
    

    intermediate_file = "{}/{}.{}.{}.nc".format(path, stattype_name, date.strftime('%Y%m'), parameter_name)
    
    first_file = False
    # 1.2. Check if intermediate file exist, and if not, make it, either local or S3
    if uses3:
        file_exist = does_s3_file_exist(intermediate_file)
        if not file_exist: first_file=True #netcdf.create_new_intermediate_file(intermediate_file, parameter, date, uses3)
    else:
        file_exist = ostools.does_file_exist(intermediate_file)
        if not file_exist: first_file=True #netcdf.create_new_intermediate_file(intermediate_file, parameter, date)

    if not first_file:
    # 1.3. Use the intermediate file. If on s3, retrieve it, if not, use the local file
        if uses3:
            # 1.3.1. Retrieve the file
            bytesobject = retrieve_s3_file(intermediate_file)
            # 1.3.2. Read the file to a netcdf object
            data = netcdf.read_from_bytes(bytesobject)
        else:
            data = netcdf.read_from_file(intermediate_file)

        # At this point the relevant dataset has been read in. We are now ready to update the numbers within it.
        # To do that we must first read the input data from the gribfiles

        return data, intermediate_file
    else:
        return None, intermediate_file


def retrieve_grib_data(filename:str, parameter:str, date:dt.datetime) -> OrderedDict:
    """Retrieve data from grib file

    Parameters
    ----------
    filename : str
        gribfile
    parameter : str
        which danra parameter are we working with
    date : dt.datetime
        analysis date

    Returns
    -------
    OrderedDict
        Output data
    """
    

    #1. Define the grib file name and extract it from the tarball
    gribfile = get_expected_gribfile(filename, parameter, date)

    local_relative_gribfile = extract_gribfile_from_tarball(filename, 'tmp/', gribfile)

    # 2. Read the grib file

    if parameter == 't2m':
        indicatorOfParameter = 11
        levelType = 105
        level = 2
        accumulated = 0
        timeRangeIndicator = 0

    gribReader = grib(local_relative_gribfile, indicatorOfParameter, levelType, level, timeRangeIndicator)
    
    # 3. Read the data
    data = gribReader.get_data()

    return data
