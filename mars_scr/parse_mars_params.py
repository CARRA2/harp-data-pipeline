import os
import sys
import pandas as pd
from collections import OrderedDict
from rich.console import Console
from rich.table import Table

all_data=OrderedDict()
cols=["leveltype","type","params","levellist"]
table = Table(title="parameters")
for col in cols:
    all_data[col]=[]
    table.add_column(col)
with open("all_codes.out","r") as f:
    for line in f.readlines():
        #print(line)
        # ['class=rr', 'expver=prod', 'levtype=ml', 'origin=no-ar-ce', 'stream=oper', 'type=an', 'param=130/131/132/133/246/247/260028/260155/260257/75/76', 'levelist=1/10/11/12/13/14/15/16/17/18/19/2/20/21/22/23/24/25/26/27/28/29/3/30/31/32/33/34/35/36/37/38/39/4/40/41/42/43/44/45/46/47/48/49/5/50/51/52/53/54/55/56/57/58/59/6/60/61/62/63/64/65/7/8/9\n']
        split_line = line.split(",")
        #take data. ignore first two fields:
        # class and expver
        this_level = split_line[2].split("=")[1]
        this_type = split_line[5].split("=")[1]
        this_param = split_line[6].split("=")[1]
        all_data["leveltype"].append(this_level)
        all_data["type"].append(this_type)
        all_data["params"].append(this_param)
        #if len(this_param.split("/")) >= 15:
        #    import pdb
        #    pdb.set_trace()
        if "sfc" not in line:
            this_llist = split_line[7].rstrip().split("=")[1]
        else:
            this_llist = "None"
        all_data["levellist"].append(this_llist)
        table.add_row(f"{this_level}",f"{this_type}",f"{this_param}",f"{this_llist}")
console=Console()
console.print(table)
#df = pd.DataFrame(all_data,columns=cols)
#print(df.to_markdown())


