import numpy as np
import numpy.ma as ma
import matplotlib
matplotlib.use('Agg')
from matplotlib import cm
from matplotlib.colors import ListedColormap
import matplotlib.pyplot as plt
import sys
import argparse
import os
import yaml
import cartopy.crs as ccrs
import cartopy.feature as cfeature
import datetime
import copy
import glob
import pyproj

import eccodes as ecc
import re
from collections import OrderedDict
import gc
import pygrib


def check_codes(gribfile,skey):
    '''
    check some grib codes
    '''
    f = open(gribfile)
    while 1:
        gid = ecc.codes_grib_new_from_file(f)
        if gid is None:
            break
        keys = ('name', 'shortName', 'levelType','typeOfLevel','level','param')
        check_key =  ecc.codes_get(gid, "name")
        #print(check_key)
        if check_key == skey:
            for key in keys:
                str_id = ecc.codes_get(gid, key)
                int_id = ecc.codes_get(gid, key,ktype=int)
                print(f'string for {key}: {str_id}')
                #print(f'int for {key}: {int_id}')


def read_vars(gribfile,params):
    '''
    Reads a file that contains only one time step
    '''
    print("in read_vars")
    ds = {}
    vars = copy.deepcopy(params)
    f = pygrib.open(gribfile)
    was_found=False
    for msg in f:
        for param in vars:
            if vars[param]['param']== str(msg['param']) and vars[param]["level"]==msg["level"] and vars[param]["typeOfLevel"]==msg['typeOfLevel'] and vars[param]["levelType"]==msg["levelType"]:
                print(f'found {vars[param]}')
                vars[param]['msg'] = msg
                was_found=True
        if not was_found:        
            #quick check for when it doesnt find anything
            for param in vars:
                print(vars[param]['param'])
                if vars[param]['param']== str(msg['param']):
                    print(f"{param} not found. Printing some info")
                    this_param=msg["param"]
                    this_level=msg["level"]
                    this_tlevel=msg['typeOfLevel']
                    this_ltype=msg["levelType"]
                    print("level :{this_level}")
                    print("typeOfLevel {this_tlevel}")
                    print("levelType {this_ltype}")
                    print("Original params:")
                    print(params)
                    for key in ["param","level","typeOfLevel","levelType"]:
                        new_params = {param:{"param":this_param,"level":this_level,
                                             "typeOfLevel":this_tlevel,"levelType":this_ltype}}
                    print(new_params)    
                    sys.exit(0)
            
    for param in vars:
        msghit = vars[param]['msg']
        nx = msghit['Nx']
        ny = msghit['Ny']
        date = msghit['date']
        hour = msghit['hour']
        fcstep = msghit['step']
        lons = msghit['longitudes'].reshape((ny,nx))
        lats = msghit['latitudes'].reshape((ny,nx))
        lat0 = msghit['LaDInDegrees']
        lon0 = msghit['LoVInDegrees']
        lat1 = msghit['Latin1InDegrees']
        lat2 = msghit['Latin2InDegrees']
        val = ma.masked_values(msghit['values'].reshape((ny,nx)),msghit['missingValue'])
        name = msghit['parameterName']
        vars[param]['field'] = val
        dt = datetime.datetime.strptime(str(date)+str(hour),"%Y%m%d%H")
        lons2 = np.where(lons>180,lons-360,lons)
        lon0 = np.where(lon0>180,lon0-360,lon0)
        proj = ccrs.LambertConformal(central_latitude=lat0,
                                 central_longitude=lon0,
                                 standard_parallels=(lat1, lat2))
        ds['misc'] = {'date':dt,
                      'lons':lons2,
                      'lats':lats,
                      'proj':proj,
                      'fcstep':fcstep}
        ds['params'] = vars

    return ds

def plot_t2m(ifile,params,suf_png):
    '''
     Plot t2m and wind velocity
    '''
    print(f"Plotting {params} for {ifile}")
    ds = read_vars(ifile,params)
    fig=t2m(ds)
    print(f"Saving plot to {suf_png}")
    plt.savefig(suf_png)
    fig.clf()
    plt.close(fig)
    gc.collect()

def t2m(ds):
    lons = ds['misc']['lons']
    lats = ds['misc']['lats']
    proj = ds['misc']['proj']
    dt = ds['misc']['date']
    fcstep = ds['misc']['fcstep']

    # Plotting parameters
    t_colors = ['#ffffff','#e6e6e6','#cccccc','#b3b3b3','#ae99ae','#7a667a','#330066','#590080','#8000ff',
                '#0080ff','#00ccff','#00ffff','#26e699','#66bf26','#bfe626','#ffff80','#ffff00','#ffda00',
                '#ffb000','#ff7300','#ff0000','#cc0000','#80002c','#cc3d6e','#ff00ff','#ff80ff','#ffbfff',
                '#e6cce6','#e6e6e6']
    t_levels = np.array([-80,-70,-60,-52,-48,-44,-40,-36,-32,-28,-24,-20,-16,-12,-8,-4,0,
                4,8,12,16,20,24,28,32,36,40,44,48,52,56])
    variable = [key for key in ds["params"].keys()][0]
    print(f"Using {variable} to plot temperature")
    # Fields to plot
    #t2m = ds['params']['t2m']['field'] - 273.15
    t2m = ds['params'][variable]['field'] - 273.15

    fig = plt.figure(figsize=[12,9])
    ax = plt.axes(projection=proj)

    CS = ax.contourf(lons,lats,t2m,transform=ccrs.PlateCarree(),colors=t_colors,levels=t_levels)
    plt.colorbar(CS,shrink=0.5,orientation='vertical')

    ax.coastlines('50m')
    ax.gridlines()

    #plt.title("T2M \n%s UTC + %dh" % (dt.strftime('%Y-%m-%d %H:00'), fcstep))
    period=dt.strftime('%Y%m')
    plt.title(f"{variable} {period}")

    return fig
 

def surface_pressure(ds):
    '''
    This function uses only one file as input
    '''
    lons = ds['misc']['lons']
    lats = ds['misc']['lats']
    proj = ds['misc']['proj']
    dt = ds['misc']['date']
    fcstep = ds['misc']['fcstep']

    PRJ = pyproj.Proj(proj.proj4_init)

    # Plotting parameters
    #pcontours = np.arange(960,1060,50)
    pcontours = np.arange(900,1100,4)
    #pressure_levels = [-400,-200,-100,-20,0,20,100,200,400]
    pressure_levels = [100,200,300,400,500,600,700,800,900]
    pressure_colors = ['navy','dodgerblue','forestgreen','limegreen','white','yellow','darkorange','red','saddlebrown']

    # Fields to plot. 
    #mslp = ds['params']['sp']['field']/100 #conver to hPa
    mslp = ds['params']['mslp']['field']/100 #conver to hPa
    #pressure_levels = np.linspace(start=mslp.data.min(),stop=mslp.data.max(),num=9) #[0,100,200,300,400,500,600,700,800]
    print(mslp.data.min())
    print(mslp.data.max())
    fig = plt.figure(figsize=[12,9],edgecolor='k')
    ax = plt.axes(projection=proj)
    CS = ax.contour(lons,lats,mslp,
                    transform=ccrs.PlateCarree(),
                    levels=pcontours,
                    colors='k',
                    zorder=3,
                    linewidths=[2,1,1,1,1])

    ax.clabel(CS,inline=1,fmt='%d')
    #turning this off for the monent
    #CS2 = ax.contourf(lons,lats,mslp,
    #                      transform=ccrs.PlateCarree(),
    #                      levels=pressure_levels,
    #                      colors=pressure_colors,
    #                      zorder=2,
    #                      alpha=0.9)
    #plt.colorbar(CS2,shrink=0.5,orientation='vertical')

    land_50m = cfeature.NaturalEarthFeature('physical', 'land', '50m',
                                            edgecolor='face',
                                            facecolor=cfeature.COLORS['land'])

    ax.add_feature(land_50m)
    ax.coastlines('50m')
    ax.gridlines()

    x0,y0 = PRJ(lons[0,0],lats[0,0])
    x1,y1 = PRJ(lons[-1,-1],lats[-1,-1])
    #print(f"Plot limits: x0,y0: {x0,y0} and x1,y1: {x1,y1}")
    N = 10000
    #ax.set_xlim(x0-N,x1+N)
    #ax.set_ylim(y0-N,y1+N)
    #plt.title("acc precip and MSLP \n%s UTC + %dh" % (dt.strftime('%Y-%m-%d %H:00'), fcstep))
    title_pre="Surface pressure\n"

    plt.title(title_pre+"%s"%(dt.strftime('%Y%m')))
    #plt.title(title_pre+"%s UTC + %dh" % (dt.strftime('%Y%m'), fcstep))

def plot_sp(ifile,params,suf_png):
    '''
     Plot t2m and wind velocity
    '''
    print(f"Plotting sp for {ifile}")
    ds = read_vars(ifile,params)
    fig=surface_pressure(ds)
    plt.savefig(suf_png)
    #fig.clf()
    #plt.close(fig)
    #gc.collect()


def plot_wind_vel(ifile,params,suf_png):
    '''
     Plot wind velocity
    '''
    print("Plotting wind velocity")
    ds = read_vars(ifile,params)
    fig=wind_vel(ds)
    plt.savefig(suf_png)

    fig.clf()
    plt.close(fig)
    gc.collect()


def wind_vel(ds):
    u = ds['params']['10u']['field']
    v = ds['params']['10v']['field']
    lons = ds['misc']['lons']
    lats = ds['misc']['lats']
    proj = ds['misc']['proj']
    dt = ds['misc']['date']
    fcstep = ds['misc']['fcstep']#
    PRJ = pyproj.Proj(proj.proj4_init)
    wind_speed = np.sqrt(u**2 + v**2)
    ws_levels = [5,10,15,20,25,30,40,50]
    jet = cm.get_cmap('jet',25)
    newcolors = jet(np.linspace(0, 1, 256))
    white = np.array([1,1,1,1])
    lightgrey = np.array([200/256,200/256,200/256,1])
    darkgrey = np.array([100/256,100/256,100/256,1])
    newcolors[0:5,:] = white
    newcolors[5:19, :] = lightgrey
    newcolors[19:38,:] = darkgrey
    newcmp = ListedColormap(newcolors)
    ny,nx = lons.shape
    sx = slice(0,nx,35)
    sy = slice(0,ny,35)
    fig = plt.figure(figsize=[12,9],edgecolor='k')
    ax = plt.axes(projection=proj)
    CS = ax.quiver(lons[sy,sx],lats[sy,sx],u[sy,sx],v[sy,sx],
                   scale=300,
                   transform=ccrs.PlateCarree(),
                   zorder=3)
    CS2 = ax.pcolormesh(lons,lats,wind_speed,
                      transform=ccrs.PlateCarree(),
                      cmap=newcmp,
                      vmin=0,vmax=40,
                      zorder=1,
                      alpha=0.9)
    plt.colorbar(CS2,shrink=0.5,orientation='vertical')
    ax.coastlines('50m',zorder=2)
    ax.gridlines()
    x0,y0 = PRJ(lons[0,0],lats[0,0])
    x1,y1 = PRJ(lons[-1,-1],lats[-1,-1])
    N = 10000
    ax.set_xlim(x0-N,x1+N)
    ax.set_ylim(y0-N,y1+N)
    plt.title("Wind velocity \n%s UTC + %dh" % (dt.strftime('%Y-%m-%d %H:00'), fcstep))
    return fig

                

if __name__=="__main__":

    yyyy="2022"
    mm="02"
    day="01"
    origin="no-ar-cw"
    prod="backlog"
    bpath="/ec/res4/scratch/nhd/mars-pull"
    leveltype="sfc"
    ftype="fc"
    daily=False
    monthly=True
    check=False #print some codes and exit

    params = {'10u':{"param":"165","level":10,"typeOfLevel":"heightAboveGround","levelType":"sfc"},
    '10v':{"param":"166","level":10,"typeOfLevel":"heightAboveGround","levelType":"sfc"}}
    param_short_name="u10" #t2m,sp

    params = {'t2m':{"param":"167","level":2,"typeOfLevel":"heightAboveGround","levelType":"sfc"}}
    param_short_name="t2m"
    #this is surface pressure
    params = {'sp':{"param":"134","level":0,"typeOfLevel":"surface","levelType":"sfc"}}
    param_short_name="sp"
    #this is mslp
    params = {'mslp':{"param":"151","level":0,"typeOfLevel":"meanSea","levelType":"sfc"}}
    param_short_name="mslp"

    #this is Minimum temperature at 2 metres since previous post-processing
    param_long_name="Minimum temperature at 2 metres since previous post-processing"
    params = {'mn2t':{"param":"202","level":2,"typeOfLevel":"heightAboveGround","levelType":"sfc"}}
    param_short_name="mn2t"
    #this is Maximum temperature at 2 metres since previous post-processing
    params = {'mx2t':{"param":"201","level":2,"typeOfLevel":"heightAboveGround","levelType":"sfc"}}
    param_short_name="mx2t"
    param_long_name="Maximum temperature at 2 metres since previous post-processing"

    #gribfile="/ec/res4/scratch/nhd/mars-pull/backlog/no-ar-ce/2021/07/daily_mean_no-ar-ce_an_sfc_20210715_insta.grib"
    if daily: gribfile=os.path.join(bpath,prod,origin,yyyy,mm,"_".join(["daily_mean",origin,ftype,leveltype,yyyy+mm+day,"insta"])+".grib")

    if monthly: gribfile=os.path.join(bpath,prod,origin,yyyy,mm,"_".join(["monthly_mean",origin,ftype,leveltype,yyyy+mm])+".grib")
    if check:
        #check_codes(gribfile,"10 metre U wind component")
        #check_codes(gribfile,"Mean sea level pressure")
        check_codes(gribfile,param_long_name)
        sys.exit(0)
    if daily:
        gribfile=os.path.join(bpath,prod,origin,yyyy,mm,"_".join(["daily_mean",origin,ftype,leveltype,yyyy+mm+day,"insta"])+".grib")
        outfig="_".join(["daily_"+param_short_name,origin,yyyy+mm+day])+".png"
        if param_short_name == "t2m" or param_short_name == "mn2t":
            plot_t2m(gribfile,params,outfig)
        if param_short_name == "sp" or param_short_name == "mslp":
            plot_sp(gribfile,params,outfig)
        if param_short_name == "u10":
            plot_wind_vel(gribfile,params,outfig)
    if monthly:
        gribfile=os.path.join(bpath,prod,origin,yyyy,mm,"_".join(["monthly_mean",origin,ftype,leveltype,yyyy+mm])+".grib")
        print(f"Reading {gribfile}")
        outfig="_".join(["monthly_"+param_short_name,origin,yyyy+mm])+".png"
        if param_short_name in ["t2m","mn2t","mx2t"]:
            plot_t2m(gribfile,params,outfig)
        if param_short_name == "sp" or param_short_name == "mslp":
            plot_sp(gribfile,params,outfig)
        if param_short_name == "u10":
            plot_wind_vel(gribfile,params,outfig)
    else:
        print("Monthly not done yet")
        sys.exit(0)
