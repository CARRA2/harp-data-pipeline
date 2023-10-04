"""
Functions to create the families
"""
from ecflow import Defs,Suite,Task,Edit

import ecflow as ecf

def create_1fam_2tas(familyname:str, 
                     taskname1:str, 
                     taskname2:str) -> ecf.Family:
    """
    Returns one family definition with two tasks
    """
    family = ecf.Family(familyname,
                Task(taskname1),
                Task(taskname2))

    return family

def create_1fam_3tas(familyname:str, 
                     taskname1:str, 
                     taskname2:str,
                     taskname3:str) -> ecf.Family:
    """
    Returns one family definition with three tasks
    """
    
    family = ecf.Family(familyname,
                Task(taskname1),
                Task(taskname2),
                Task(taskname3))

    return family

def create_1fam_1tas(familyname:str, 
                     taskname1:str) -> ecf.Family:
    """
    Returns one family definition with one task
    """
    family = ecf.Family(familyname,
                Task(taskname1))

    return family

def create_carra_backlog(familyname:str) -> ecf.Family:
    """
    Returns carra backlog definitin
    """
    family = ecf.Family(suiteName,
                Task("daily_means"),
                Task("confirm_daily"),
                Task("monthly_means"),
                Task("correct_tp"),
                Task("create_report"),
                Task("archive_to_ecfs"))

    return family
