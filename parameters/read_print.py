import pandas as pd
from rich import print
from rich.table import Table
from rich.console import Console

# These are the number of levels found in each grib file I produced
# Taking these from the count_all.sh script under bashscripts/backlog
nlevels = {"ml":65, "pl":23,"hl":11,"sol":2}

def format_rich_table(title:str, df: pd.DataFrame) -> pd.DataFrame:
    """
    formats data from gribfile gfile
    in a rich table.
    Returns dataframe and prints table on screen if requested
    """
    table = Table(title=title)
    columns=[]
    #add the index column first
    #table.add_column("i")
    for col in df.columns:
        table.add_column(col)
        columns.append(col)
    table_list=[]
    for ind in df.index:
        #row=[str(ind+1)] + [str(df[col][ind]) for col in df.columns]
        row=[str(df[col][ind]) for col in df.columns]
        table_list.append(row)
    for row in table_list:
        table.add_row(*row)
    console=Console()
    console.print(table)

# columns :['name', 'param', 'leveltype', 'ftype', 'ptype']
df=pd.read_csv("summary_params.csv")
levels=["sfc","ml","hl","pl","sol"]
#simple selection by level type
df_sfc = df[df["leveltype"] == "sfc"] 
df_ml = df[df["leveltype"] == "ml"] 
df_pl = df[df["leveltype"] == "pl"] 
df_hl = df[df["leveltype"] == "hl"] 

#df_accum = df_sfc[df_sfc["ftype"] == "fc"]
#Print the accumulated parameters
df_accum = df[df["ptype"] == "accum"]
num=df_accum.shape[0]
format_rich_table(f"accumulated: {num} parameters on sfc levels", df_accum[["name","param"]])

#Print the ml levels
num=df_ml.shape[0]
nl=nlevels["ml"]
format_rich_table(f"ml levels (an): {num} parameters on {nl} levels", df_ml[["name","param"]])

#Print the hl levels
num=df_hl.shape[0]
nl=nlevels["hl"]
format_rich_table(f"hl levels (an): {num} parameters on {nl} levels", df_hl[["name","param"]])

#Print the pl levels
num=df_pl.shape[0]
nl=nlevels["pl"]
format_rich_table(f"pl levels (an): {num} parameters on {nl} levels", df_pl[["name","param"]])

#Print the fc/sfc levels (insta)
df_sfc = df[(df["leveltype"] == "sfc") & (df["ftype"] == "fc") & (df["ptype"] == "insta")] 
num=df_sfc.shape[0]
format_rich_table(f"sfc levels (fc): {num} parameters", df_sfc[["name","param"]])

#Print the an/sfc levels (insta)
df_sfc = df[(df["leveltype"] == "sfc") & (df["ftype"] == "an") & (df["ptype"] == "insta")] 
num=df_sfc.shape[0]
format_rich_table(f"sfc levels (an): {num} parameters", df_sfc[["name","param"]])
#print(df_accum.to_markdown(index=False))

#Print the soil moisture params
df_sol = df[(df["leveltype"] == "sol") & (df["ftype"] == "an") & (df["ptype"] == "insta")] 
num=df_sol.shape[0]
nl=nlevels["sol"]
format_rich_table(f"sol levels (an): {num} parameters on {nl} levels", df_sol[["name","param"]])
