import os
from ecflow import Defs,Suite,Task,Edit
import ecflow as ecf

def create_family(family_name:str, taskname1:str, taskname2:str) -> ecf.Family:
    family = ecf.Family(family_name,
                Task(taskname1),
                Task(taskname2))
    return family


if __name__=='__main__':
    suiteName = "suiteMeans"
    suiteOut = suiteName+".def"
    print("Creating suite definition")

    #ECF_HOME=os.environ.get('ECF_HOME', '.')
    #ECF_INCLUDE=os.environ.get('ECF_INCLUDE', '.')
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
