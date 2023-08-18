#!/usr/bin/env python

import pandas as pd
import subprocess
import os
import sys
from rich.console import Console
from rich.table import Table
from rich import print
import re
import calendar
import calplot
from datetime import datetime
from collections import OrderedDict
from matplotlib.colors import ListedColormap

expand_title = {"an_sfc": "surface params",
               "an_ml": "model level params",
               "an_pl": "pressure level params",
               "an_hl": "height level params",
               "an_sol": "soil level params",
               "fc_sfc_ins":"surface level inst fcst params",
               "fc_sfc_mm":"surface level min/max inst fcst params",
               "fc_sfc_acc":"surface level accum fcst params"}
def get_expected():
    """
    Get the expected number of parameters per file from
    the env variables in env.sh
    """
    nlevel = OrderedDict()
    exp_an = OrderedDict()
    exp_fc = OrderedDict()
    for ltype in ["HL","ML","PL","SOL"]:
        nlevel[ltype] = int(os.getenv("N_"+ltype))
    nlevel["SFC"] = 1
    evar=["CARRA_PAR_AN_HL","CARRA_PAR_AN_ML", "CARRA_PAR_AN_PL",
           "CARRA_PAR_AN_SFC", "CARRA_PAR_AN_SOL"]
    npar=OrderedDict()
    for var in evar:
        ltype = var.split("_")[-1]
        nvar = len(os.getenv(var).split("/"))
        exp_an[ltype.lower()]  = nvar*nlevel[ltype]

    nvar = len(os.getenv("CARRA_PAR_FC_SFC_IN").split("/"))
    exp_fc["sfc_ins"]= nvar

    nvar = len(os.getenv("CARRA_PAR_FC_SFC_MM").split("/"))
    exp_fc["sfc_mm"]= nvar

    nvar = len(os.getenv("CARRA_PAR_FC_ACC").split("/"))
    exp_fc["sfc_acc"]= nvar
        
    return exp_an,exp_fc

def full_month(period,stream):
    #create a full df here
    cols = ["date","stream","ftype","ltype","expected","got","availability"]
    df_day_fill=pd.DataFrame(columns=cols)
    year=int(period[0:4])
    month=int(period[4:6])
    ndays=calendar.monthrange(year, month)[1]
    month=str(month).zfill(2)
    start_date = f'{year}-{month}-01'
    end_date  = f'{year}-{month}-{ndays}'
    all_days = [d for d in pd.date_range(start=start_date, end=end_date, freq='D')]
    exp_an,exp_fc = get_expected()
    ftype="an"
    for ltype in ["hl","ml","pl","sol","sfc"]:
        nexpect = exp_an[ltype]
        ngot = nexpect
        avail = 100.0
        for day in all_days:
             date = datetime.strftime(day,"%Y%m%d")
             data_row = pd.DataFrame({"date":[date],"stream":[stream],"ftype":[ftype],
                                     "ltype":[ltype],"expected":[nexpect],
                                     "got":[ngot],"availability":[avail]},columns=cols)
             df_day_fill=pd.concat([df_day_fill,data_row],ignore_index=True)
    ftype="fc"
    for ltype in ["sfc_ins","sfc_acc","sfc_mm"]:
        nexpect = exp_fc[ltype]
        ngot = nexpect
        avail = 100.0
        for day in all_days:
             date = datetime.strftime(day,"%Y%m%d")
             data_row = pd.DataFrame({"date":[date],"stream":[stream],"ftype":[ftype],
                                     "ltype":[ltype],"expected":[nexpect],
                                     "got":[ngot],"availability":[avail]},columns=cols)
             df_day_fill=pd.concat([df_day_fill,data_row],ignore_index=True)
        
    df_day_fill["datetime"] = [datetime.strptime(d,"%Y%m%d") for d in df_day_fill.date]

    return df_day_fill



def plot_calendar(df:pd.DataFrame,ftype:str,ltype:str,stream:str,year:str) -> None:
    """Plot the calendar
    :param df: dataframe
    :type df: pandas dataframe
    :param ftype: file type
    :type ftype: str 
    :param ltype: level type
    :type ltype: str
    
    :rtype: None
    :return: None
    """
    df_sel = df[(df.ftype == ftype) & (df.ltype==ltype)]
    nsize = df_sel.shape[0]
    print(f"Found {nsize} in {ftype} {ltype}")
    outfile = "_".join(["avail",ftype,ltype,stream,year])+".png"
    add_title=expand_title[f"{ftype}_{ltype}"]
    set_title = f"Daily means availability {add_title}"
    if nsize == 0:
        print("No data")
        return
    days=df_sel.set_index(pd.DatetimeIndex(df_sel['datetime']))
    color_list = ['green' if i == 100  else 'yellow' if i < 100 and i > 0 else "red" for i in range(0,101)]
    cmap=ListedColormap(color_list)
    #cmap="YlGn"
    #df_sel["fraction"] = [avail/100. for avail in df_sel.availability]
    events = pd.Series(df_sel.availability.to_numpy(), index=days.index)
    #this one works fine for some
    #fig,ax=calplot.calplot(events, textformat='{:.0f}', textfiller='-', cmap='YlGn',figsize=(20,16),colorbar=False,suptitle=set_title,vmin=0,vmax=100)
    all_values=events.to_list()
    #only write numbers if not full
    if any(x< 100 for x in all_values): 
        fig,ax=calplot.calplot(events,yearlabel_kws={'color': 'black',"fontsize":12},linewidth=1.2,edgecolor="black",colorbar=False,suptitle=set_title,vmin=0,vmax=100,cmap=cmap,textformat='{:.0f}',textfiller='')
    else:
        fig,ax=calplot.calplot(events,yearlabel_kws={'color': 'black',"fontsize":12},linewidth=1.2,edgecolor="black",colorbar=False,suptitle=set_title,vmin=0,vmax=100,cmap=cmap)
    #fig,ax=calplot.calplot(events, textformat='{:.0f}', textfiller='0', cmap='YlGn',colorbar=False,suptitle=set_title,vmin=0,vmax=100)
    #fig.colorbar(ax,orientation='horizontal',cmap="YlGn")
    cbar=fig.colorbar(ax[0].get_children()[1], ax=ax.ravel().tolist(), orientation='horizontal',shrink=0.9, pad = 0.15)
    import matplotlib.pyplot as plt
    plt.rcParams['font.size'] = 8
    #plt.rc('font', family='Courier')
    #cbar.ax.set_ylim(0, 100)
    #fig.colorbar(orientation='horizontal',cmap="YlGn")
    #fig,ax=calplot.calplot(events, cmap='YlGn', colorbar=True) #False)
    fig.savefig(outfile,bbox_inches='tight',pad_inches=0,orientation="landscape")


def parse_data(outfile,period,stream):
    with open(outfile,"r") as f:
        lines=f.readlines()
    lines_clean=[]
    lines = [l.strip() for l in lines]
    search_str = f"Errors for period: {period}, stream: {stream}"
    get_index = lines.index(search_str)
    without_get = lines[get_index + 1:]
    cols = ["date","stream","ftype","ltype","expected","got","availability"]
    df_day=pd.DataFrame(columns=cols)
    df_month=pd.DataFrame(columns=cols)
    avoid_lines =["missing","ERROR","incomplete"]
    for line in without_get[1:]:
         if not any(x in line for x in avoid_lines):
             split_all = line.split(":")
             expect = split_all[2]
             gotthis = split_all[1]
             ngot = int(re.findall(r'\d+', gotthis)[0])
             nexpect = int(re.findall(r'\d+', expect)[0])
             fname = split_all[0].split()[-1]
             #daily_mean_no-ar-cw_fc_sfc_20221201.grib2
             try:
                 extract = fname.split("daily_")[-1].replace(".grib2","")
                 _,mean_type,ftype,ltype,date = extract.split("_")
                 #mean_type="daily"
                 avail = round(100*(ngot/nexpect),2)
                 data_row = pd.DataFrame({"date":[date],"stream":[stream],"ftype":[ftype],
                                         "ltype":[ltype],"expected":[nexpect],
                                         "got":[ngot],"availability":[avail]},columns=cols)
                 df_day=pd.concat([df_day,data_row],ignore_index=True)
             except:
                 extract = fname.split("monthly_")[-1].replace(".grib2","")
                 paja1,paja2,ftype,ltype,date = extract.split("_")
                 year=int(period[0:4])
                 month=int(period[4:6])
                 ndays=calendar.monthrange(year, month)[1]
                 avail = round(100*(ngot/nexpect),2)
                 data_row = pd.DataFrame({"date":[date],"stream":[stream],"ftype":[ftype],
                                         "ltype":[ltype],"expected":[nexpect],
                                         "got":[ngot],"availability":[avail]},columns=cols)
                 df_month=pd.concat([df_month,data_row],ignore_index=True)
         else:
             print(f"Jumping line {line}")
    df_day["datetime"] = [datetime.strptime(d,"%Y%m%d") for d in df_day.date]
    df_month["datetime"] = [datetime.strptime(d,"%Y%m") for d in df_month.date]
    if df_day.empty:
        #create a full df here
        year=int(period[0:4])
        month=int(period[4:6])
        ndays=calendar.monthrange(year, month)[1]
        print(f"No errors in {period} for {stream}")
        all_days = [d for d in pd.date_range(start=f'{year}-{month}-01', end=f'{year}-{month}-{ndays}', freq='D')]
        exp_an,exp_fc = get_expected()
        ftype="an"
        for ltype in ["hl","ml","pl","sol","sfc"]:
            nexpect = exp_an[ltype]
            ngot = nexpect
            avail = 100.0
            for day in all_days:
                 date = datetime.strftime(day,"%Y%m%d")
                 data_row = pd.DataFrame({"date":[date],"stream":[stream],"ftype":[ftype],
                                         "ltype":[ltype],"expected":[nexpect],
                                         "got":[ngot],"availability":[avail]},columns=cols)
                 df_day=pd.concat([df_day,data_row],ignore_index=True)
        ftype="fc"
        for ltype in ["sfc_ins","sfc_acc","sfc_mm"]:
            nexpect = exp_fc[ltype]
            ngot = nexpect
            avail = 100.0
            for day in all_days:
                 date = datetime.strftime(day,"%Y%m%d")
                 data_row = pd.DataFrame({"date":[date],"stream":[stream],"ftype":[ftype],
                                         "ltype":[ltype],"expected":[nexpect],
                                         "got":[ngot],"availability":[avail]},columns=cols)
                 df_day=pd.concat([df_day,data_row],ignore_index=True)
            
        df_day["datetime"] = [datetime.strptime(d,"%Y%m%d") for d in df_day.date]
        #print(f"Size of dummy df {df_day.shape}")
    #else:
    #    print(df_day.to_markdown(index=False))
    #fillup the missing days using a dummy dataframe that assumes all is complete.
    #merge and set second data set as priority
    print(f"Merging the period {period}")
    df_day_full = full_month(period,stream)
    #print(f"Full month {df_day_full.shape}")
    df_day_merge = pd.concat([df_day_full,df_day],sort=False)
    df_day_merge.drop_duplicates(['date','stream','ftype','ltype'],keep='last',inplace=True)
    del df_day_full
    return df_day_merge,df_month
##################################
def print_table(df):
    df2 = df.copy()
    #reduce printing, select only non repeated? Maybe it will drop something important
    #df2 = df2.drop_duplicates('shortName',keep="first")
    for sel_name in df2["shortName"]:
        df_sel = df2[df2["shortName"]  == sel_name]
        if "AN" in gfile:
            df_sel.sort_values(by=["level"],inplace=True)
        else:
            df_sel.sort_values(by=["level","time","step"],inplace=True)
        table_title = df_sel["name"].values[0]
        table_code = df_sel["paramId"].values[0]
        table = Table(title=f"{table_title} (shortName: {sel_name}, paramId: {table_code})")
        for col in ["level","levelType","date","time","step"]:
            table.add_column(col)
        for k,name in enumerate(df_sel["name"]):
            sname = df_sel["shortName"].values[k]
            level = df_sel["level"].values[k]
            ltype = df_sel["levelType"].values[k]
            time = df_sel["time"].values[k]
            this_step = df_sel["step"].values[k]
            table.add_row(f"{level}",f"{ltype}",f"{date}",f"{time}",f"{this_step}")
        console.print(table)
if __name__ == "__main__":
    outfile=sys.argv[1]
    if "," in outfile:
        df_list=[]
        outfiles=outfile.split(",")
        for outfile in outfiles:
            print(f"Using output file {outfile}")
            bname = os.path.split(outfile)[-1]
            stream = bname.split("_")[1]
            period = bname.split("_")[2].replace(".txt","")
            df_day,df_month = parse_data(outfile,period,stream)
            df_list.append(df_day)
            #print(df_day.shape)
        year=period[0:4]
        df_plot=pd.concat(df_list,sort=False)
        plot_calendar(df_plot,"an","hl",stream,year)
        plot_calendar(df_plot,"an","ml",stream,year)
        plot_calendar(df_plot,"an","pl",stream,year)
        plot_calendar(df_plot,"an","sfc",stream,year)
        plot_calendar(df_plot,"an","sol",stream,year)
        plot_calendar(df_plot,"fc","sfc_ins",stream,year)
        plot_calendar(df_plot,"fc","sfc_acc",stream,year)
        plot_calendar(df_plot,"fc","sfc_mm",stream,year)
    else:
        print(f"Please provide list of reports separated by commas")
        sys.exit(1)
    #wanna plot all year at once. Not using this for the moment
    #else:
    #    print(f"Using output file {outfile}")
    #    import pdb
    #    pdb.set_trace()
    #    bname = os.path.split(outfile)[-1]
    #    stream = bname.split("_")[1]
    #    period = bname.split("_")[2].replace(".txt","")
    #    df_day,df_month=parse_data(outfile,period,stream)
    #    plot_calendar(df_day,"an","pl")
