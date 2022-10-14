"""
Create a family for an ecflow process
Create the directory structure
"""
import os
from ecflow import Defs,Suite,Task,Edit
import ecflow as ecf
import ecf_families as ecfams
from collections import OrderedDict
import shutil
def create_ecf_def_back(suiteName:str,
                   ECF:dict) -> ecf.Defs:
    """
    Setup the ecflow definitions in   the standard way
        defs = ecf.Defs(
            ecf.Suite(suiteName,
                ecf.Edit(ECF_INCLUDE=ECF["include"], ECF_HOME=ECF["home"], ECF_HOST=ECF["host"], ECF_PORT=ECF["port"]),
                ecfams.create_1fam_3tas('mars_stage', 'stage1', 'stage2','stage3'),
                ecfams.create_1fam_2tas('mars_retrieve', 'retrieve1', 'retrieve2','retrieve3'),
                ecfams.create_1fam_2tas('mars_split', 'split1', 'split2')
                )
                )

    """
    print("Using troika setup for definitions")
    defs = ecf.Defs(
                ecf.Suite(suiteName,
                ecf.Edit(QUEUE = "nf", SCHOST="hpc",
                         ECF_JOB_CMD = "/usr/local/bin/troika submit -o %ECF_JOBOUT% %SCHOST% %ECF_JOB%",
                         ECF_KILL_CMD = "/usr/local/bin/troika kill %SCHOST% %ECF_JOB%",
                         ECF_STATUS_CMD = "/usr/local/bin/troika monitor %SCHOST% %ECF_JOB%",
                         ECF_INCLUDE=ECF["include"], ECF_HOME=ECF["home"], 
                         ECF_HOST=ECF["host"], ECF_PORT=ECF["port"]),
                #ecfams.create_1fam_3tas('mars_stage', 'stage1', 'stage2','stage3'),
                #ecfams.create_1fam_3tas('mars_retrieve', 'retrieve1', 'retrieve2','retrieve3'),
                ecfams.create_1fam_2tas('daily_means', 'calc_daily_means','prep_synoptic_means'),
                ecfams.create_1fam_2tas('monthly_means', 'calc_monthly_means', 'calc_synoptic_means'),
                ecfams.create_1fam_2tas('mars_archive', 'archive_daily', 'archive_monthly')
                )
                )
    return defs 

def create_ecf_def_prod(suiteName:str,
                   ECF:dict,
                   use_troika:bool) -> ecf.Defs:
    """
    Setup the ecflow definitions in   the standard way

    """
    troika_conf = "/home/nhd/scripts/carra/carra_means/ecf_scr/troika.yml"
    if use_troika:
        print("Using troika setup for definitions")
        defs = ecf.Defs(
                    ecf.Suite(suiteName,
                    ecf.Edit(QUEUE = "nf", SCHOST="hpc",
                             ECF_JOB_CMD = "/usr/local/bin/troika submit -o %ECF_JOBOUT% %SCHOST% %ECF_JOB%",
                             ECF_KILL_CMD = "/usr/local/bin/troika kill %SCHOST% %ECF_JOB%",
                             ECF_STATUS_CMD = "/usr/local/bin/troika monitor %SCHOST% %ECF_JOB%",
                             ECF_INCLUDE=ECF["include"], ECF_HOME=ECF["home"], 
                             ECF_HOST=ECF["host"], ECF_PORT=ECF["port"]),
                    ecfams.create_1fam_2tas('daily_means', 'calc_daily_means',"prep_synoptic_means"),
                    ecfams.create_1fam_2tas('monthly_means', 'calc_monthly_means', 'calc_synoptic_means'),
                    ecfams.create_1fam_2tas('mars_archive', 'archive_daily', 'archive_monthly')
                    )
                    )
    else:    
        print("Using standard setup for definitions")
        defs = ecf.Defs(
                ecf.Suite(suiteName,
                    ecf.Edit(ECF_INCLUDE=ECF["include"], ECF_HOME=ECF["home"], ECF_HOST=ECF["host"], ECF_PORT=ECF["port"]),
                    ecfams.create_1fam_1tas('daily_means', 'calc_daily_means'),
                    ecfams.create_1fam_2tas('monthly_means', 'calc_monthly_means', 'calc_synoptic_means')
                    )
                    )
    return defs             


def setup_host() -> OrderedDict:
    """
    Setup the host definitions.
    All variables are based on env variables, so
    no input variables
    """
    ECF = OrderedDict()
    ECF["host"] = os.environ.get("HOSTNAME")
    ECF["home"] =os.getcwd()
    ECF["include"] = os.getcwd()
    ECF["port"] = int(os.getuid()) + 1500
    return  ECF



if __name__=='__main__':
    import argparse
    from argparse import RawTextHelpFormatter
    parser = argparse.ArgumentParser(description='''
            Example usage: python3 create_suite.py -suite "suiteMeans" -prod''',
            formatter_class=argparse.ArgumentDefaultsHelpFormatter)

    parser.add_argument('-suite',metavar='Name of the suite',
                        help = "Name of the suite",
                        type=str,
                        default=None,
                        required=True)
    parser.add_argument('-prod',action='store_true') # set to false by default
    parser.add_argument('-backlog',action='store_true') # set to false by default
    parser.add_argument('-use_troika',action='store_true') # set to false by default

    args = parser.parse_args()
    suiteName = args.suite
    use_troika = args.use_troika
    suiteOut = suiteName+".def"
    ECF = setup_host()
    #this is the directory containing the templates for each task
    templates = os.path.join(ECF["home"],"templates")
    print(f"Creating suite {suiteOut}")
    if args.prod:
        #Creates 3 families: carra_grib2_split (1 task): splits the data in the carra_grib2 dir in sep files
        #                     daily means (2 tasks): calc daily mean
        #                    mars_split (2 tasks)
        print(f"Creating production suite")
        families = ["daily_means","monthly_means","mars_archive"]
        defs = create_ecf_def_prod(suiteName,ECF,use_troika)
    elif args.backlog:
        #Creates 3 families: mars_stage (3 tasks), 
        #                    mars_retrieve (3 tasks)
        #                    mars_split (2 tasks)
        print(f"Creating backlog suite")
        #families = ["mars_stage","mars_retrieve","mars_split"]
        families = ["mars_stage","mars_retrieve","daily_means","monthly_means","mars_archive"]
        defs = create_ecf_def_back(suiteName,ECF)
        #defs = ecf.Defs(
        #    ecf.Suite(suiteName,
        #        ecf.Edit(ECF_INCLUDE=ECF["include"], ECF_HOME=ECF["home"], ECF_HOST=ECF["host"], ECF_PORT=ECF["port"]),
        #        ecfams.create_1fam_3tas('mars_stage', 'stage1', 'stage2','stage3'),
        #        ecfams.create_1fam_2tas('mars_retrieve', 'retrieve1', 'retrieve2','retrieve3'),
        #        ecfams.create_1fam_2tas('mars_split', 'split1', 'split2')
        #        )
        #        )

    else:
        print("Doing nothing")
        sys.exit(0)

    #print the definitions on the screen
    print(defs)
    #create the directory structure for each family    
    for family in families:
        fam_dir = os.path.join(ECF["home"],suiteName,family)
        if not os.path.isdir(fam_dir):
            os.makedirs(fam_dir)
        #copy the templates here
        for f in os.listdir(os.path.join(templates,family)):
            print(f"Copying template {f} to {fam_dir}")
            shutil.copyfile(os.path.join(templates,family,f),os.path.join(fam_dir,f))

    
    print("Checking job creation: .ecf -> .job0")
    print(defs.check_job_creation())
    
    print(f"Saving definition to file {suiteOut}")
    defs.save_as_defs(suiteOut)
