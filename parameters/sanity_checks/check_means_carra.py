#Read the means from nc file, read the means from the grib file, take differences and dump the data
import xarray as xr
import os
jason_data = "/ec/res4/scratch/nhd/CARRA/jason_data"
ncfile = os.path.join(jason_data,"t2m-alt-01-2021.nc")
#ncfile  = "modified_test.nc"
ds_alt=xr.open_dataset(ncfile)
gfile = os.path.join(jason_data,"monthly_mean_no-ar-cw_an_sfc_202101.grib")
from danraio import grib as grib

indicatorOfParameter=167
levelType=103
level=2
timeRangeIndicator=0
gribReader = grib(gfile, indicatorOfParameter, levelType, level, timeRangeIndicator)
ds_carra = gribReader.get_data()
import datetime
data_carra = ds_carra["values"][datetime.datetime(2021, 1, 1, 0, 0)]
data_alt = ds_alt["T2M"].data
diff = data_carra - data_alt

ds_dump = ds_alt.copy()
ds_dump = ds_dump.rename({'T2M': "T2m_diff"})
ds_dump["T2m_diff"].data = diff
ds_dump.to_netcdf("differences.nc")

