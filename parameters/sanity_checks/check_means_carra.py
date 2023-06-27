#Read the means from nc file, read the means from the grib file, take differences and dump the data
import xarray as xr
import os
#ncfile = os.path.join(data_path,"t2m-alt-01-2021.nc")

#t2m
data_path = "/ec/res4/scratch/nhd/CARRA/jason_data"
ncfile = os.path.join(data_path,"t2m-alt-01-2023.nc")

#TP
data_path= "/ec/res4/scratch/nhd/mars-pull/backlog/no-ar-cw/2023/01"
ncfile = os.path.join(data_path,"TP-alt-01-2023.nc")

ds_alt=xr.open_dataset(ncfile)

data_path="/ec/res4/scratch/nhd/mars-pull/backlog/no-ar-cw/2023/01"
#T2m:
gfile = os.path.join(data_path,"monthly_mean_no-ar-cw_an_sfc_202301.grib2") #for T2m

#TP:
gfile = os.path.join(data_path,"monthly_mean_accum_no-ar-cw_fc_sfc_202301.grib2") #for TP
from danraio import grib as grib

##T2m
#indicatorOfParameter=167
#levelType=103
#level=2
#timeRangeIndicator=0
#variable_file="T2M"
#out_diff="differences_T2M_202301.nc"
#YEAR=2023
#MONTH=1
#DAY=1
#HOUR=0

#TP
indicatorOfParameter=228228 #note: this is really "param" when reading the grib2 file, but still calling it like in the grib1 format
levelType=1
level=0
timeRangeIndicator=0
variable_file="TP"
out_diff="differences_TP_202301.nc"
#note, for the accum quantities this can vary
YEAR=2022
MONTH=12
DAY=31
HOUR=12

gribReader = grib(gfile, indicatorOfParameter, levelType, level, timeRangeIndicator)
ds_carra = gribReader.get_data()


import datetime
print(ds_carra["values"].keys())
data_carra = ds_carra["values"][datetime.datetime(YEAR,MONTH,DAY, HOUR, 0)]
data_alt = ds_alt[variable_file].data
diff = data_carra - data_alt
new_variable = variable_file+"_diff"
ds_dump = ds_alt.copy()
ds_dump = ds_dump.rename({variable_file: new_variable})
ds_dump[new_variable].data = diff

ds_dump.to_netcdf(out_diff)

