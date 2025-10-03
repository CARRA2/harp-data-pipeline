"""Utility module for files
"""
import datetime as dt
import requests
import argparse
from requests.packages.urllib3.exceptions import InsecureRequestWarning
requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
import ssl
ssl._create_default_https_context = ssl._create_unverified_context
#from dmit import ostools
import random

from typing import Tuple, Union

class DanraFiles:

    def __init__(self, args:argparse.Namespace) -> None:
        super().__init__()

        path = args.path
        output_path = args.output_path
        stats = args.stats.split(':')
        parameters = args.parameter.split(':')
        limit = args.limit
        batch_limit = args.batch_limit

        postfix = self.define_file_postfix(parameters, stats)

        self.danra_files = ostools.find_files(path,
                                              recursive=True,
                                              onlyfiles=True,
                                              fullpath=True,
                                              postfix=postfix)

        if batch_limit: random.shuffle(self.danra_files)

        danra_files_not_processed, parameters_not_processed, stats_not_processed, danra_files_not_processed_dates = self.find_files_not_processed(parameters, stats, limit, batch_limit)

        use_s3 = 's3yes' if args.use_s3 == True else 's3no'

        jobs = list(zip(danra_files_not_processed, parameters_not_processed, stats_not_processed, danra_files_not_processed_dates))
        self.jobs = [j+tuple([output_path, use_s3]) for j in jobs]
        #print(self.jobs)


    def define_file_postfix(self, parameters:list, stats:list) -> Union[str, None]:
        """
        Define the postfix for the files to be processed
        """
        postfix = None

        if len(parameters) == 1 and len(stats) == 1:
            if parameters[0] == 't2m' and stats[0] == 'monthly_mean_full_day':
                postfix = 'ANALYSIS.tgz'

        return postfix


    def find_files_not_processed(self, parameters:list, stats:list, limit:bool = False, batch_limit:bool = False) -> Tuple[list, list, list]:

        # https://m1fdcltdev.dmi.dk/danra-fm/get-files?filename=test&varname=t2m&filedate=20201101
        fm_host_get="http://m1fdcltdev.dmi.dk/danra-fm/get-files"

        danra_files_not_processed_files = []
        danra_files_not_processed_parameters = []
        danra_files_not_processed_stattypes = []
        danra_files_not_processed_dates = []

        i=0
        b = 0
        for p in parameters:
            for stattype in stats:
                for f in self.danra_files:

                    if limit: 
                        if i>=2: break

                    if batch_limit:
                        if i>=10: break

                    #Extract filedate from filename
                    danrafile = f.split('/')[-1]
                    dl = [int(k) for k in danrafile.split('_')[0:3]]
                    danrafile_date = dt.datetime(dl[0],dl[1],dl[2])

                    params={'danrafile':danrafile, 'varname':p, 'filedate': danrafile_date.strftime('%Y%m%d'),
                            'statstype': stattype}

                    resp = requests.get(fm_host_get, params=params, allow_redirects=True, verify=False)
                    if not resp.status_code==200:
                        print('A request error occured: {}'.format(resp.status_code))
                        continue
                    
                    try:
                        was_file_in_db = resp.json()['found_file']
                    except KeyError:
                        print('warning: request error in response occured for file {}'.format(f))
                        was_file_in_db = True # Set to bypass if statement
                        continue

                    if not was_file_in_db:
                        danra_files_not_processed_files.append(f)
                        danra_files_not_processed_parameters.append(p)
                        danra_files_not_processed_stattypes.append(stattype)
                        danra_files_not_processed_dates.append(danrafile_date)
                        print("Found DANRA file: {}".format(danrafile))
                        i+=1
                    else:
                        print("DANRA file: {}, was already processed for this job".format(danrafile))
                        b+=1
                        if b>=50: break

        return danra_files_not_processed_files, danra_files_not_processed_parameters, danra_files_not_processed_stattypes, danra_files_not_processed_dates


def update_files_processed(danra_file_processed:str, parameter:str, stattype:str, date:dt.datetime) -> None:
        #    https://m1fdcltdev.dmi.dk/danra-fm/update-files?danrafile=test&varname=t2m&filedate=20201101
        # &indicatorOfParameter=11&levelType=103&level=2&timeRangeIndicator=0

    fm_host_update="http://m1fdcltdev.dmi.dk/danra-fm/update-files"

    if parameter == 't2m':
        indicatorOfParameter = 11
        levelType = 103
        level = 2
        timeRangeIndicator = 0
    else:
        indicatorOfParameter = None
        levelType = None
        level = None
        timeRangeIndicator = None

    params= {'danrafile':danra_file_processed, 'varname':parameter, 'filedate': date.strftime('%Y%m%d'),
                'statstype': stattype, 'indicatorOfParameter':indicatorOfParameter, 'levelType':levelType,
            'level':level, 'timeRangeIndicator':timeRangeIndicator}

    resp = requests.get(fm_host_update, params=params, allow_redirects=True, verify=False)
    if not resp.status_code==200:
        print('A request error occured: {}'.format(resp.status_code))
        return
    
    if resp.json()['success'] == True:
        print("Updated FM with DANRA file: {}".format(danra_file_processed))

    return

    # @staticmethod
    # def update_files_processed(danra_file_processed:str, parameter:str, stattype:str, date:dt.datetime) -> None:

    #     #https://m1fdcltdev.dmi.dk/danra-fm/update-files?danrafile=test&varname=t2m&filedate=20201101
    #     #&indicatorOfParameter=11&levelType=103&level=2&timeRangeIndicator=0

    #     # fm_host_update="http://m1fdcltdev.dmi.dk/danra-fm/update-files"

    #     # if parameter == 't2m':
    #     #     indicatorOfParameter = 11
    #     #     levelType = 103
    #     #     level = 2
    #     #     timeRangeIndicator = 0
    #     # else:
    #     #     indicatorOfParameter = None
    #     #     levelType = None
    #     #     level = None
    #     #     timeRangeIndicator = None

    #     # params= {'danrafile':danra_file_processed, 'varname':parameter, 'filedate': date.strftime('%Y%m%d%H'),
    #     #          'statstype': stattype, 'indicatorOfParameter':indicatorOfParameter, 'levelType':levelType,
    #     #         'level':level, 'timeRangeIndicator':timeRangeIndicator}

    #     # resp = requests.get(fm_host_update, params=params, allow_redirects=True, verify=False)
    #     # if not resp.status_code==200:
    #     #     print('A request error occured: {}'.format(resp.status_code))
    #     #     return
        
    #     # print(resp.json())


    #     # https://m1fdcltdev.dmi.dk/danra-fm/get-files?filename=test&varname=t2m&filedate=20201101
    #     # fm_host_get="http://m1fdcltdev.dmi.dk/danra-fm/get-files"

    #     # params={'danrafile':danra_file_processed, 'varname':parameter, 'filedate': date.strftime('%Y%m%d'),
    #     #         'statstype': stattype}

    #     # resp = requests.get(fm_host_get, params=params, allow_redirects=True, verify=False)
    #     # if not resp.status_code==200:
    #     #     print('A request error occured: {}'.format(resp.status_code))
    #     #     return

    #     # try:
    #     #     was_file_in_db = resp.json()['found_file']
    #     # except KeyError:
    #     #     print('warning: request error in response occured for file {}'.format(danra_file_processed))
    #     #     was_file_in_db = True
        
      
    #     return
