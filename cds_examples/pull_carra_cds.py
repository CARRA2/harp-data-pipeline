"""
This scripts needs a .cdsapirc with
contents like
url: {api-url}
key: {uid}:{api-key}
which can be obtained as described here
https://cds.climate.copernicus.eu/api-how-to
"""
import cdsapi
  
c = cdsapi.Client()
#        'variable': '2m_temperature',

#sampe retrievals

# Analysis
c.retrieve(
 'reanalysis-carra-single-levels',
    {
        'format': 'grib',
        'variable': 'all',
        'level_type': 'surface_or_atmosphere',
        'domain': 'west_domain',
        'product_type': 'analysis',
        'year': '2012',
        'month': '07',
        'day': ["01" ],
        'time': [
            '00:00', '03:00', '06:00',
            '09:00', '12:00', '15:00',
            '18:00', '21:00',
        ],

    },
    'an-carra-single-levels.grib')

c.retrieve(
 'reanalysis-carra-height-levels',
    {
        'format': 'grib',
        'variable': 'all',
        'domain': 'west_domain',
        'product_type': 'analysis',
        'year': '2012',
        'month': '07',
        'day': ["01" ],
        'time': [
            '00:00', '03:00', '06:00',
            '09:00', '12:00', '15:00',
            '18:00', '21:00',
        ],
    },
    'an-carra-height-levels.grib')

c.retrieve(
 'reanalysis-carra-pressure-levels',
    {
        'format': 'grib',
        'variable': 'all',
        'domain': 'west_domain',
        'product_type': 'analysis',
        'year': '2012',
        'month': '07',
        'day': ["01" ],
        'time': [
            '00:00', '03:00', '06:00',
            '09:00', '12:00', '15:00',
            '18:00', '21:00',
        ],
    },
  'an-carra-pressure-levels.grib')

#########################################################
# forecast
#########################################################

c.retrieve(
 'reanalysis-carra-single-levels',
    {
        'format': 'grib',
        'variable': 'all',
        'level_type': 'surface_or_atmosphere',
        'domain': 'west_domain',
        'product_type': 'forecast',
        'year': '2012',
        'month': '07',
        'day': ["01" ],
        'time': [
            '00:00', '03:00', '06:00',
            '09:00', '12:00', '15:00',
            '18:00', '21:00',
        ],
        'leadtime_hour': [
            '1', '2', '3',
            '4', '5', '6',
            '9', '12', '15',
            '18', '21', '24',
            '27', '30',
        ],

    },
    'fc-carra-single-levels.grib')


c.retrieve(
 'reanalysis-carra-height-levels',
    {
        'format': 'grib',
        'variable': 'all',
        'domain': 'west_domain',
        'product_type': 'forecast',
        'year': '2012',
        'month': '07',
        'day': ["01" ],
        'time': [
            '00:00', '03:00', '06:00',
            '09:00', '12:00', '15:00',
            '18:00', '21:00',
        ],
        'leadtime_hour': [
            '1', '2', '3',
            '4', '5', '6',
            '9', '12', '15',
            '18', '21', '24',
            '27', '30',
        ],
    },
    'fc-carra-height-levels.grib')

c.retrieve(
 'reanalysis-carra-pressure-levels',
    {
        'format': 'grib',
        'variable': 'all',
        'domain': 'west_domain',
        'product_type': 'forecast',
        'year': '2012',
        'month': '07',
        'day': ["01" ],
        'time': [
            '00:00', '03:00', '06:00',
            '09:00', '12:00', '15:00',
            '18:00', '21:00',
        ],
        'leadtime_hour': [
            '1', '2', '3',
            '4', '5', '6',
            '9', '12', '15',
            '18', '21', '24',
            '27', '30',
        ],
    },
  'fc-carra-pressure-levels.grib')

