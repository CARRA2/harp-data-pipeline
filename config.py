from __future__ import absolute_import
from pathlib import Path,PurePath
import os
import sys
from os import path
env_arxiv = os.getenv("ARXIVCONF_YML")
CONFIG_ARXIV=env_arxiv
levels_std = {"hl":103,"ml":105,"pl":100,"sfc":1,"sol":151}
levels_non_std = {"151":101, "165":103, "166":103, "167":103, "207":103, "260242":103, "260260" :103, "260430": 177,"201":103, "202":103}

print(f"CONFIG: using {CONFIG_ARXIV} for archive details")
class archive_info():      # for database globals
    def __init__(self, yaml_file = CONFIG_ARXIV):
        self.yaml_file = yaml_file
        self.yaml = self.read_yaml()

    def read_yaml(self):
        import yaml
        with open(self.yaml_file, "r") as f:
            return yaml.safe_load(f)
        

global arxivconf
archive_conf = archive_info()

