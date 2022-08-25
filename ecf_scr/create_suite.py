"""
Create a family for an ecflow process
Create the directory structure
"""
import os
from ecflow import Defs,Suite,Task,Edit
import ecflow as ecf

def create_family(family_name:str, 
                  taskname1:str, 
                  taskname2:str) -> ecf.Family:
    """
    returns the family definition (the def file)   
    """
    
    family = ecf.Family(family_name,
                Task(taskname1),
                Task(taskname2))
    return family

def create_directory_suite(suiteName: str,
                           taskname1:str,
                           taskname2: str) -> None:
    """
    Creates the directory structure for the suite,
    as well as the corresponding ecf files
    """

    suite_text_means = f'''
    %include "../../head.h"
    echo "Task1: mars call"
    mars << EOF
    retrieve,
    class=rr,
    date={dates},
    expver=prod,
    levtype={leveltype},
    origin={origin},
    param={param},
    step={step},
    stream=oper,
    time={time},
    type={ftype},
    target="{target_file}"
    EOF
    %include "../../tail.h"
    '''


    suite_text_means = f'''

    %include "../../head.h"
    ndays={ndays}
    echo "I am {taskname1} in family1: grib_mean. Starting the mean calculation"
    {grib_mean_path}/grib_mean.x -i {infile} -o {outfile} -k date -n {ndays}
    %include "../../tail.h"
    '''
    
    if not os.path.isdir(suiteName):
        os.makedirs(suiteName)

if __name__=='__main__':
    #Example suite. Maybe set up with cli arguments   
    suiteName = "suiteMeans"
    suiteOut = suiteName+".def"

    print(f"Creating suite {suiteOut}")
    ECF_HOST = os.environ.get("HOSTNAME")
    ECF_HOME=os.getcwd()
    ECF_INCLUDE=os.getcwd()
    ECF_PORT = int(os.getuid()) + 1500

    defs = ecf.Defs(
            ecf.Suite(suiteName,
                ecf.Edit(ECF_INCLUDE=ECF_INCLUDE, ECF_HOME=ECF_HOME, ECF_HOST=ECF_HOST, ECF_PORT=ECF_PORT),
                create_family('family1', 'task1', 'task2'),
                create_family('family2', 'task1', 'task2'),
                )
            )

    print(defs)
    
    print("Checking job creation: .ecf -> .job0")
    print(defs.check_job_creation())
    
    print(f"Saving definition to file {suiteOut}")
    defs.save_as_defs(suiteOut)
    #TODO: create the directory structure
    #create_directory_suite()
