#!/usr/bin/env python3
"""Build and submit selected CARRA2 ecFlow suites."""

import argparse
import json
import os
import re
import sys
from pathlib import Path

import yaml

from config_loader import ConfigLoader
from parameter_manager import ParameterManager
from worklist import daily_input_params, describe_daily_unions, load_worklist


LIB = Path(__file__).absolute().parent.parent
STREAM_NAMES = {"no-ar-cw": "west", "no-ar-ce": "east", "no-ar-pa": "pan_arctic"}
LEVELS = ("hl", "pl", "sfc", "ml")
PROCESSING = (
    "daily-sums", "monthly-sums", "daily-means-analysis",
    "daily-means-forecast", "monthly-means-analysis", "daily-minmax",
    "monthly-minmax",
)
FLAGS = {
    "daily-sums": "DAILY_SUMS",
    "monthly-sums": "MONTHLY_SUMS",
    "daily-means-analysis": "DAILY_MEANS_AN",
    "daily-means-forecast": "DAILY_MEANS_FC",
    "monthly-means-analysis": "MONTHLY_MEANS_AN",
    "daily-minmax": "DAILY_MINMAX",
    "monthly-minmax": "MONTHLY_MINMAX",
}


def build_argument_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-yaml", help="YAML submission settings; CLI options override them")
    parser.add_argument("--worklist", help="JSON missing-data worklist")
    parser.add_argument("-p", "--period")
    parser.add_argument("--period-start")
    parser.add_argument("--period-end")
    parser.add_argument("--period-range", help="Inclusive YYYYMM:YYYYMM range")
    parser.add_argument("--processing", nargs="+", choices=PROCESSING)
    parser.add_argument("--all", action="store_true", help="Select all supported processing types")
    for option, name in (
        ("daily-sums", "daily-sums"), ("monthly-sums", "monthly-sums"),
        ("daily-means-an", "daily-means-analysis"),
        ("daily-means-fc", "daily-means-forecast"),
        ("monthly-means-an", "monthly-means-analysis"),
        ("daily-minmax", "daily-minmax"), ("monthly-minmax", "monthly-minmax"),
    ):
        parser.add_argument("--" + option, dest="selected", action="append_const", const=name)
    parser.add_argument("--parameter-set")
    parser.add_argument("--param-levels", nargs="+", choices=LEVELS)
    parser.add_argument("--override", action="append", nargs=2, metavar=("PARAMETER", "VALUES"))
    for level in ("sfc", "ml", "pl", "hl", "sol", "acc", "fc-sfc"):
        parser.add_argument("--params-" + level)
    parser.add_argument("-n", "--suite-name")
    parser.add_argument("-b", "--nbatch", type=int)
    parser.add_argument("-c", "--config")
    parser.add_argument("-s", "--streams", help="Comma-separated stream names")
    parser.add_argument("--max-period-batches", type=int)
    parser.add_argument("--force", action="store_true", default=None)
    parser.add_argument("--suspended", action="store_true", default=None, help="Leave the submitted suite suspended")
    parser.add_argument("--ecf-host")
    parser.add_argument("--ecf-port", type=int)
    parser.add_argument("--ecfproj-lib", help="Project directory accessible to the ecFlow server and jobs")
    parser.add_argument("--workdir")
    parser.add_argument("--means-tools-dir")
    parser.add_argument("--means-output", help="Shared data directory for processing and daily-analysis archiving")
    parser.add_argument("--min-monthly-days", type=int, help="Minimum available days for monthly SFC means")
    parser.add_argument("--dbase", help="Archive Database name (marser or marsscratch)")
    parser.add_argument("--expver", help="Experiment fetching and archiving")
    parser.add_argument("--dry-run", action="store_true", default=None)
    parser.add_argument("--output-def")
    parser.add_argument("--output-json")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    return parser


def periods(start, end):
    def parse(value):
        value = str(value)
        if not re.fullmatch(r"[0-9]{6}", value) or int(value[:4]) == 0 or not 1 <= int(value[4:]) <= 12:
            raise ValueError("period must be a valid YYYYMM month")
        return int(value[:4]), int(value[4:])

    year, month = parse(start)
    end_year, end_month = parse(end)
    if (year, month) > (end_year, end_month):
        raise ValueError("period start must not be later than period end")
    result = []
    while (year, month) <= (end_year, end_month):
        result.append(f"{year:04d}{month:02d}")
        if month == 12:
            year, month = year + 1, 1
        else:
            month += 1
    return result


def read_settings(path):
    if not path:
        return {}
    with open(path, encoding="utf-8") as source:
        settings = yaml.safe_load(source)
    if not isinstance(settings, dict):
        raise ValueError("submission YAML must contain a mapping")
    allowed = {
        "period", "period_start", "period_end", "period_range", "processing", "worklist",
        "parameter_set", "param_levels", "parameter_overrides", "suite_name",
        "nbatch", "config", "streams", "max_period_batches", "force",
        "ecf_host", "ecf_port", "ecfproj_lib", "workdir", "means_tools_dir", "means_output", "dbase", "expver",
        "dry_run", "suspended", "output_def", "output_json", "scheduler_host", "queue",
        "account", "parallel_limit", "min_monthly_days",
    }
    unknown = set(settings) - allowed
    if unknown:
        raise ValueError("unknown submission settings: " + ", ".join(sorted(unknown)))
    return settings


def resolve_settings(args):
    settings = read_settings(args.from_yaml)

    def value(name, default=None):
        cli = getattr(args, name)
        return cli if cli is not None else settings.get(name, default)

    worklist_path = value("worklist")
    if worklist_path is not None and (not isinstance(worklist_path, str) or not worklist_path):
        raise ValueError("worklist must be a nonempty file path")
    if worklist_path and (args.all or args.processing or args.selected):
        raise ValueError("--worklist cannot be combined with processing options")

    # A CLI period specification replaces the YAML period specification.
    if any((args.period, args.period_start, args.period_end, args.period_range)):
        period, start, end, period_range = args.period, args.period_start, args.period_end, args.period_range
    else:
        period = settings.get("period")
        start, end = settings.get("period_start"), settings.get("period_end")
        period_range = settings.get("period_range")
    choices = sum(bool(x) for x in (period, start or end, period_range))
    if choices > 1 or (not worklist_path and choices != 1):
        raise ValueError("provide one period, one period range, or both period-start and period-end")
    if period_range:
        parts = str(period_range).split(":")
        if len(parts) != 2 or not all(parts):
            raise ValueError("period range must be YYYYMM:YYYYMM")
        start, end = parts
    elif period:
        start = end = period
    if start:
        start = periods(start, start)[0]
    if end:
        end = periods(end, end)[0]
    if start and end and start > end:
        raise ValueError("period start must not be later than period end")
    if not worklist_path and (not start or not end):
        raise ValueError("both period-start and period-end are required")

    streams = value("streams", None if worklist_path else os.environ.get("ECFPROJ_STREAMS") or "no-ar-pa")
    if isinstance(streams, str):
        streams = streams.split(",")
    if streams is not None:
        if (not isinstance(streams, list) or not streams
                or any(not isinstance(stream, str) or stream not in STREAM_NAMES for stream in streams)):
            raise ValueError("streams must be selected from " + ", ".join(STREAM_NAMES))
        if len(set(streams)) != len(streams):
            raise ValueError("streams must not contain duplicates")

    worklist_plan, worklist_warnings = None, []
    if worklist_path:
        worklist_plan, worklist_warnings = load_worklist(worklist_path, start, end, streams)
        if not worklist_plan:
            detail = "\n".join(worklist_warnings)
            raise ValueError("worklist has no supported entries matching the filters" + ("\n" + detail if detail else ""))
        worklist_warnings.extend(describe_daily_unions(worklist_plan))
        selected_periods = sorted(worklist_plan)
        origins = {origin for entries in worklist_plan.values() for origin in entries}
        streams = [stream for stream in STREAM_NAMES if stream in origins]
        used = {product for entries in worklist_plan.values() for products in entries.values() for product in products}
        processing = [product for product in PROCESSING if product in used]
    else:
        selected_periods = periods(start, end)
        if args.all:
            processing = list(PROCESSING)
        else:
            processing = args.processing or args.selected or settings.get("processing", [])
            if args.processing and args.selected:
                processing = args.processing + args.selected
        if not isinstance(processing, list) or not processing:
            raise ValueError("select at least one processing type")
        if any(item not in PROCESSING for item in processing):
            raise ValueError("unknown processing type in " + repr(processing))
        processing = list(dict.fromkeys(processing))
    nbatch = value("nbatch", 4)
    max_batches = value("max_period_batches", 1)
    for name, number in (("nbatch", nbatch), ("max-period-batches", max_batches)):
        if isinstance(number, bool) or not isinstance(number, int) or number < 1:
            raise ValueError(f"{name} must be a positive integer")
    port = value("ecf_port")
    if port is None:
        try:
            port = int(os.environ.get("ECF_PORT") or "3141")
        except ValueError as exc:
            raise ValueError("ECF_PORT must be an integer") from exc
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        raise ValueError("ecf-port must be an integer between 1 and 65535")
    param_set = value("parameter_set", "default")
    loader = ConfigLoader()
    loader.validate()
    params = loader.get_parameter_set(param_set)
    suite_defaults = loader.config.get("suite_defaults")
    if not isinstance(suite_defaults, dict):
        raise ValueError("suite_defaults must be a mapping in job_selections.yaml")
    scheduler = {}
    for name in ("scheduler_host", "queue", "account"):
        scheduler[name] = settings.get(name, suite_defaults.get(name))
        if not isinstance(scheduler[name], str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", scheduler[name]):
            raise ValueError(f"{name} must contain only letters, digits, underscores or hyphens")
    parallel_limit = settings.get("parallel_limit", suite_defaults.get("parallel_limit"))
    if isinstance(parallel_limit, bool) or not isinstance(parallel_limit, int) or parallel_limit < 1:
        raise ValueError("parallel_limit must be a positive integer")
    overrides = settings.get("parameter_overrides", {})
    if not isinstance(overrides, dict):
        raise ValueError("parameter_overrides must be a mapping")
    overrides = dict(overrides)
    for key, override in args.override or []:
        overrides[key] = override
    for level in ("sfc", "ml", "pl", "hl", "sol", "acc", "fc-sfc"):
        override = getattr(args, "params_" + level.replace("-", "_"))
        if override is not None:
            key = "fc-sfc" if level == "fc-sfc" else ("fc-" if level == "acc" else "an-") + level
            overrides[key] = override
    if worklist_path and (overrides or value("param_levels") is not None):
        raise ValueError("--worklist cannot be combined with parameter or level overrides")
    allowed_overrides = {"an-hl", "an-ml", "an-pl", "an-sfc", "an-sol", "fc-acc", "fc-sfc"}
    if any(not isinstance(key, str) for key in overrides):
        raise ValueError("parameter override names must be strings")
    unknown = set(overrides) - allowed_overrides
    if unknown:
        raise ValueError("unknown parameter overrides: " + ", ".join(sorted(unknown)))
    manager = ParameterManager()

    def normalized(raw):
        if not isinstance(raw, (str, list)):
            raise ValueError("parameters must be a list or comma/slash-separated string")
        text = manager.normalize_params(raw)
        if not re.fullmatch(r"[0-9]+(?:/[0-9]+)*", text):
            raise ValueError("parameters must be numeric codes separated by commas or slashes")
        return text

    parameter_values = {}
    for section, keys in (("analysis", LEVELS), ("forecast", ("acc", "sfc", "sfc_mm", "sfc_in"))):
        for key in keys:
            try:
                parameter_values[("AN_" if section == "analysis" else "FC_") + key.upper()] = normalized(params[section][key])
            except KeyError as exc:
                raise ValueError(f"missing parameter set entry {section}/{key}") from exc
    try:
        parameter_values["AN_SOL"] = normalized(params["analysis"]["sol"])
    except KeyError as exc:
        raise ValueError("missing parameter set entry analysis/sol") from exc
    for key, raw in overrides.items():
        section, level = key.split("-", 1)
        parameter_values[section.upper() + "_" + level.upper()] = normalized(raw)
    if "fc-sfc" in overrides:
        parameter_values["FC_SFC_MM"] = parameter_values["FC_SFC"]
        parameter_values["FC_SFC_IN"] = parameter_values["FC_SFC"]
        permitted = {"201", "202"} if "monthly-minmax" in processing else {"201", "202", "228029"}
        if ("daily-minmax" in processing or "monthly-minmax" in processing) and not set(parameter_values["FC_SFC"].split("/")) <= permitted:
            raise ValueError("forecast surface override contains unsupported min/max parameters")

    selected_levels = value("param_levels")
    if selected_levels is None:
        selected_levels = [level for level in LEVELS if "an-" + level in overrides] or list(LEVELS)
    if not isinstance(selected_levels, list) or not selected_levels or any(level not in LEVELS for level in selected_levels):
        raise ValueError("param-levels must contain analysis levels hl, pl, sfc or ml")
    selected_levels = [level for level in LEVELS if level in selected_levels]

    dbase = value("dbase", os.environ.get("DBASE") or "marser")
    expver = value("expver", os.environ.get("CARRA_MARS_EXPVER") or "prod")
    if not isinstance(dbase, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", dbase):
        raise ValueError("dbase must contain only letters, digits, underscores or hyphens")
    if not isinstance(expver, str) or not re.fullmatch(r"[a-zA-Z0-9]+", expver):
        raise ValueError("expver must be an alphanumeric string; quote numeric versions in YAML")
    suite_base = value("suite_name", "carra2_selected")
    if not isinstance(suite_base, str) or not re.fullmatch(r"[a-zA-Z0-9_]+", suite_base):
        raise ValueError("suite-name must contain only letters, digits and underscores")
    label = selected_periods[0]
    if len(selected_periods) > 1:
        label += "_" + selected_periods[-1]
    suite_name = suite_base + "_" + label
    config = value("config", "means")
    if not isinstance(config, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", config):
        raise ValueError("invalid system configuration name")
    project_dir = value("ecfproj_lib", suite_defaults.get("ecfproj_lib", str(LIB)))
    if not isinstance(project_dir, str) or not project_dir:
        raise ValueError("ecfproj_lib must be an absolute project directory")
    project_dir = Path(project_dir).expanduser()
    if not project_dir.is_absolute():
        raise ValueError("ecfproj_lib must be an absolute project directory")
    sbatch = project_dir / "share" / "ecf" / f"sbatch.{config}.h"
    if not sbatch.is_file() or sbatch.stat().st_size == 0:
        raise ValueError(f"configuration header not found or empty: {sbatch}")
    task_config = project_dir / "share" / "config" / f"config.{config}"
    if not task_config.is_file() or task_config.stat().st_size == 0:
        raise ValueError(f"task configuration not found or empty: {task_config}")
    workdir = value("workdir", str(Path.home() / "ecflow_suites" / suite_name / "work"))
    tools_dir = value("means_tools_dir", os.environ.get("MEANS_TOOLS_DIR") or str(project_dir.parent.parent.parent / "bin"))
    scratch = os.environ.get("SCRATCH")
    output_dir = value("means_output", suite_defaults.get("means_output") or (
        str(Path(scratch) / "mars-pull" / "carra2") if scratch else None
    ))
    if output_dir is not None:
        if not isinstance(output_dir, str) or not output_dir or not Path(output_dir).expanduser().is_absolute():
            raise ValueError("means_output must be an absolute output directory")
        output_dir = str(Path(output_dir).expanduser())
    elif any(name in processing for name in (
        "daily-means-analysis", "monthly-means-analysis",
        "daily-means-forecast", "daily-minmax", "daily-sums", "monthly-sums", "monthly-minmax",
    )):
        raise ValueError("set --means-output or means_output in YAML, or provide SCRATCH")
    min_monthly_days = value("min_monthly_days", suite_defaults.get("min_monthly_days", 27))
    if isinstance(min_monthly_days, bool) or not isinstance(min_monthly_days, int) or min_monthly_days < 1:
        raise ValueError("min_monthly_days must be a positive integer")
    force, dry_run, suspended = value("force", False), value("dry_run", False), value("suspended", False)
    if not all(isinstance(item, bool) for item in (force, dry_run, suspended)):
        raise ValueError("force, dry_run and suspended must be booleans")
    return {
        "periods": selected_periods, "processing": processing, "params": parameter_values,
        "worklist": worklist_plan, "worklist_warnings": worklist_warnings,
        "levels": selected_levels, "fc_sfc_override": "fc-sfc" in overrides,
        "suite_name": suite_name, "config": config, "nbatch": nbatch,
        "max_period_batches": max_batches, "streams": streams, "dbase": dbase,
        "expver": expver, "ecfproj_lib": str(project_dir), "workdir": str(Path(workdir).expanduser().absolute()),
        "means_tools_dir": str(Path(tools_dir).expanduser().absolute()),
        "means_output": output_dir,
        "min_monthly_days": min_monthly_days,
        "host": value("ecf_host", os.environ.get("ECF_HOST") or f"ecfg-{os.environ.get("USER")}-1"),
        "port": port, "force": force, "dry_run": dry_run, "suspended": suspended,
        "output_def": value("output_def"), "output_json": value("output_json"),
        "scheduler_host": scheduler["scheduler_host"], "queue": scheduler["queue"],
        "account": scheduler["account"], "parallel_limit": parallel_limit,
    }


def build_suite(settings, ec):
    defs = ec.Defs()
    suite = defs.add_suite(settings["suite_name"])
    if settings["suspended"]:
        suite.add_defstatus(ec.DState.suspended)
    project_dir = Path(settings["ecfproj_lib"])
    ecf_dir = project_dir / "share" / "ecf"
    variables = {
        "USER": os.environ.get("USER"), "ECFPROJ_LIB": str(project_dir), "ECFPROJ_CONFIG": settings["config"],
        "EXP": settings["suite_name"], "ECF_HOME": settings["workdir"],
        "ECF_INCLUDE": str(ecf_dir), "ECF_FILES": str(ecf_dir),
        "CARRA_PAR_FC_ACC": settings["params"]["FC_ACC"],
        "SCHOST": settings["scheduler_host"],
        "ECF_JOB_CMD": "%TROIKA% -c %TROIKA_CONFIG% submit -o %ECF_JOBOUT% %SCHOST% %ECF_JOB%",
        "ECF_KILL_CMD": "%TROIKA% -c %TROIKA_CONFIG% kill %SCHOST% %ECF_JOB%",
        "ECF_STATUS_CMD": "%TROIKA% -c %TROIKA_CONFIG% monitor %SCHOST% %ECF_JOB%",
        "QUEUE": settings["queue"], "SBU_CARRA_MEANS": settings["account"],
        "SUB_H": f"sbatch.{settings['config']}.h",
        "TASK": "", "CARRA_PERIOD": settings["periods"][0], "MEANS_SCR": str(project_dir / "bin"),
        "MEANS_TOOLS_DIR": settings["means_tools_dir"], "CARRA_MARS_EXPVER": settings["expver"],
        "DBASE": settings["dbase"], "CARRA_SELECTED_LEVELS": " ".join(settings["levels"]),
        "CARRA_SELECTED_FC_SFC": settings["params"]["FC_SFC"] if settings["fc_sfc_override"] else "__unset__",
    }
    for name, flag in FLAGS.items():
        variables["SELECTED_" + flag] = str(name in settings["processing"]).lower()
    for name, value in settings["params"].items():
        variables["CARRA_PIPE_" + name] = value
    if settings["means_output"] is not None:
        variables["MEANS_OUTPUT"] = settings["means_output"]
    variables["MAXDAY_MMEANS"] = str(settings["min_monthly_days"])
    for name, value in variables.items():
        suite.add_variable(name, value)
    suite.add_limit("par", settings["parallel_limit"])
    suite.add_limit("period_batches", settings["max_period_batches"])
    batches = []
    if "daily-sums" in settings["processing"] and settings["worklist"] is None:
        batches = ParameterManager().split_params_into_batches(settings["params"]["FC_ACC"], settings["nbatch"])
        for index, batch in enumerate(batches, 1):
            suite.add_variable(f"CARRA_PAR_FC_ACC_batch{index}", batch.replace("/", " "))
    batch_count = len(batches)
    for period in settings["periods"]:
        family = suite.add_family(period)
        family.add_variable("CARRA_PERIOD", period)
        family.add_inlimit(ec.InLimit("period_batches", "", 1, True, False))
        for stream in settings["streams"]:
            products = None if settings["worklist"] is None else settings["worklist"][period].get(stream)
            if settings["worklist"] is not None and products is None:
                continue
            selected = set(settings["processing"] if products is None else products)
            daily_levels = settings["levels"] if products is None else [
                level for level in LEVELS if "AN_" + level.upper() in products.get("daily-means-analysis", {})
            ]
            monthly_levels = settings["levels"] if products is None else [
                level for level in LEVELS if "AN_" + level.upper() in products.get("monthly-means-analysis", {})
            ]
            run = family.add_family(STREAM_NAMES[stream])
            run.add_variable("ECFPROJ_STREAM", stream)
            daily = run.add_family("daily") if selected.intersection({
                "daily-means-analysis", "daily-means-forecast", "daily-minmax", "daily-sums",
            }) else None
            monthly = run.add_family("monthly") if selected.intersection({
                "monthly-means-analysis", "monthly-sums", "monthly-minmax",
            }) else None
            archive = run.add_family("archive")
            if products is not None and daily is not None and "daily-sums" in selected:
                sum_params = daily_input_params(products, "daily-sums", "FC_ACC")
                batches = ParameterManager().split_params_into_batches("/".join(sum_params), settings["nbatch"])
                daily.add_variable("CARRA_PIPE_FC_ACC", "/".join(sum_params))
                for index, batch in enumerate(batches, 1):
                    daily.add_variable(f"CARRA_PAR_FC_ACC_batch{index}", batch.replace("/", " "))
                batch_count = max(batch_count, len(batches))
            elif products is not None:
                batches = []
            daily_an = []
            daily_sums = []
            if daily is not None:
                if "daily-means-analysis" in selected:
                    for level in daily_levels:
                        name = f"daily_mean_an_insta_{level}"
                        task = daily.add_task(name)
                        if products is not None:
                            key = "AN_" + level.upper()
                            task.add_variable("CARRA_PIPE_" + key, "/".join(
                                daily_input_params(products, "daily-means-analysis", key)
                            ))
                        daily_an.append(name)
                if "daily-means-forecast" in selected:
                    task = daily.add_task("daily_mean_fc_sfc")
                    if products is not None:
                        task.add_variable("CARRA_PIPE_FC_SFC_IN", "/".join(
                            products["daily-means-forecast"]["FC_SFC_IN"]
                        ))
                if "daily-minmax" in selected:
                    task = daily.add_task("daily_minmax_fc_sfc")
                    if products is not None:
                        task.add_variable("CARRA_PIPE_FC_SFC_MM", "/".join(
                            daily_input_params(products, "daily-minmax", "FC_SFC_MM")
                        ))
                for index in range(1, len(batches) + 1):
                    name = f"daily_sum_fc_sfc_batch{index}"
                    daily.add_task(name)
                    daily_sums.append(name)
            monthly_an = []
            if monthly is not None:
                if "monthly-means-analysis" in selected:
                    for level in monthly_levels:
                        name = f"monthly_means_an_insta_{level.upper()}"
                        task = monthly.add_task(name)
                        if products is not None:
                            key = "AN_" + level.upper()
                            task.add_variable("CARRA_PIPE_" + key, "/".join(
                                products["monthly-means-analysis"][key]
                            ))
                            if level == "sfc":
                                task.add_variable("CARRA_MONTHLY_AN_SFC_PARAMS", "/".join(
                                    products["monthly-means-analysis"][key]
                                ))
                        if level in daily_levels and "daily-means-analysis" in selected:
                            task.add_trigger(f"../daily/daily_mean_an_insta_{level} == complete")
                        monthly_an.append(name)
                if "monthly-sums" in selected:
                    name = "monthly_means_of_daily_sums"
                    task = monthly.add_task(name)
                    if products is not None:
                        task.add_variable("CARRA_PIPE_FC_ACC", "/".join(products["monthly-sums"]["FC_ACC"]))
                    if daily_sums:
                        task.add_trigger("(" + " and ".join(f"(../daily/{item} == complete)" for item in daily_sums) + ")")
                if "monthly-minmax" in selected:
                    name = "monthly_minmax"
                    task = monthly.add_task(name)
                    if products is not None:
                        task.add_variable("CARRA_SELECTED_FC_SFC", "/".join(products["monthly-minmax"]["FC_SFC_MM"]))
                    if "daily-minmax" in selected:
                        task.add_trigger("../daily/daily_minmax_fc_sfc == complete")
            archive_tasks = (
                ("daily-means-analysis", "archive_daily_mean_an", "daily", daily_an),
                ("daily-means-forecast", "archive_daily_mean_fc", "daily", ["daily_mean_fc_sfc"]),
                ("daily-minmax", "archive_daily_minmax_fc", "daily", ["daily_minmax_fc_sfc"]),
                ("daily-sums", "archive_daily_sums_fc", "daily", daily_sums),
                ("monthly-means-analysis", "archive_monthly_mean_an", "monthly", monthly_an),
                ("monthly-minmax", "archive_monthly_minmax_fc", "monthly", ["monthly_minmax"]),
                ("monthly-sums", "archive_monthly_daysum_fc", "monthly", ["monthly_means_of_daily_sums"]),
            )
            for selection, name, source_family, sources in archive_tasks:
                if selection in selected:
                    conditions = [f"(../{source_family}/{source} == complete)" for source in sources]
                    task = archive.add_task(name)
                    task.add_trigger(" and ".join(conditions))
                    if products is not None:
                        for key, params in products[selection].items():
                            task.add_variable("CARRA_PIPE_" + key, "/".join(params))
                        if selection in ("daily-means-analysis", "monthly-means-analysis"):
                            levels = daily_levels if selection == "daily-means-analysis" else monthly_levels
                            task.add_variable("CARRA_SELECTED_LEVELS", " ".join(levels))
                        elif selection in ("daily-minmax", "monthly-minmax"):
                            task.add_variable("CARRA_SELECTED_FC_SFC", "/".join(products[selection]["FC_SFC_MM"]))
    return defs, batch_count


def prepare_submission(settings, batch_count):
    tools_dir = Path(settings["means_tools_dir"])
    if not (tools_dir / "utils.sh").is_file():
        raise ValueError(f"missing {tools_dir / 'utils.sh'}")
    executable = tools_dir / "grib_mean.x"
    if not executable.is_file() or not os.access(executable, os.X_OK):
        raise ValueError(f"missing executable {executable}")
    Path(settings["workdir"]).mkdir(parents=True, exist_ok=True)
    ecf_dir = Path(settings["ecfproj_lib"]) / "share" / "ecf"
    if batch_count:
        template = (ecf_dir / "daily_sum_fc_sfc_batch_template.ecf").read_text(encoding="utf-8")
        for index in range(1, batch_count + 1):
            path = ecf_dir / f"daily_sum_fc_sfc_batch{index}.ecf"
            if not path.exists():
                path.write_text(template.replace("REPLACEBATCHNUMBER", str(index)), encoding="utf-8")


def main(argv=None):
    parser = build_argument_parser()
    args = parser.parse_args(argv)
    try:
        settings = resolve_settings(args)
        for warning in settings["worklist_warnings"]:
            print(f"WARNING: {warning}", file=sys.stderr)
        try:
            import ecflow as ec
        except ImportError as exc:
            raise RuntimeError("ecflow Python bindings are required; load the ecflow module") from exc
        defs, batch_count = build_suite(settings, ec)
        if settings["output_json"]:
            with open(settings["output_json"], "w", encoding="utf-8") as output:
                json.dump(settings, output, indent=2)
        output_def = settings["output_def"]
        if not settings["dry_run"] and not output_def:
            output_def = settings["suite_name"] + ".def"
        if output_def:
            defs.save_as_defs(str(output_def))
            print(f"Saved definition to {output_def}")
        if settings["dry_run"]:
            if not output_def:
                print(defs)
            return 0
        prepare_submission(settings, batch_count)
        client = ec.Client(settings["host"], str(settings["port"]))
        client.load(defs, force=settings["force"])
        suite_path = "/" + settings["suite_name"]
        client.suspend(suite_path)
        client.begin_suite(suite_path, True)
        if not settings["suspended"]:
            client.resume(suite_path)
        status = " (suspended)" if settings["suspended"] else ""
        print(f"Submitted {suite_path} to {settings['host']}:{settings['port']}{status}")
        return 0
    except (ValueError, OSError, RuntimeError, yaml.YAMLError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
