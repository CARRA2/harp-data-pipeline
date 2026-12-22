"""Translate missing-data worklist entries into per-period processing plans."""

import json
import re
from pathlib import Path

# TODO check that this is correct for carra2 and carra1
ANALYSIS_LEVELS = {"hl", "pl", "sfc", "ml"}
ARCHIVE_TO_SOURCE = {"235244": "173", "263006": "260649"}
REMAPPED_SOURCE_IDS = set(ARCHIVE_TO_SOURCE.values())
MINMAX_PARAMS = {"daily-minmax": {"201", "202", "228029"}, "monthly-minmax": {"201", "202"}}
MONTHLY_FOR_DAILY = {
    "daily-means-analysis": "monthly-means-analysis",
    "daily-minmax": "monthly-minmax",
    "daily-sums": "monthly-sums",
}


def daily_input_params(products, product, key):
    params = list(products[product][key])
    monthly = products.get(MONTHLY_FOR_DAILY.get(product), {}).get(key, [])
    params.extend(param for param in monthly if param not in params)
    return params


def describe_daily_unions(plan):
    warnings = []
    for period, origins in plan.items():
        for origin, products in origins.items():
            for product in MONTHLY_FOR_DAILY:
                for key, original in products.get(product, {}).items():
                    extra = [param for param in daily_input_params(products, product, key) if param not in original]
                    if extra:
                        warnings.append(
                            f"{period} {origin} {product} {key} also processes monthly parameters: {', '.join(extra)}"
                        )
    return warnings


def load_worklist(path, start=None, end=None, origins=None):
    with Path(path).open(encoding="utf-8") as source:
        rows = json.load(source)
    if not isinstance(rows, list):
        raise ValueError("worklist must contain a JSON list")

    plan = {}
    warnings = []
    for index, row in enumerate(rows, 1):
        if not isinstance(row, dict):
            raise ValueError(f"worklist entry {index} must be an object")
        period, origin = row.get("period"), row.get("origin")
        if (not isinstance(period, str) or not re.fullmatch(r"[0-9]{6}", period)
                or int(period[:4]) == 0 or not 1 <= int(period[4:]) <= 12):
            raise ValueError(f"worklist entry {index} has an invalid period")
        if origin not in ("no-ar-cw", "no-ar-ce", "no-ar-pa"):
            raise ValueError(f"worklist entry {index} has an invalid origin: {origin!r}")
        if ((start and period < start) or (end and period > end)
                or (origins is not None and origin not in origins)):
            continue
        stream, kind, level, operation = (row.get(name) for name in ("stream", "type", "levtype", "processing"))
        if any(not isinstance(value, str) or not value for value in (stream, kind, level, operation)):
            raise ValueError(f"worklist entry {index} must have stream, type, levtype and processing strings")
        raw_params = row.get("params")
        if (not isinstance(raw_params, list) or not raw_params
                or any(isinstance(p, bool) or not isinstance(p, (str, int))
                       or not re.fullmatch(r"[0-9]+", str(p)) for p in raw_params)):
            raise ValueError(f"worklist entry {index} must have a nonempty list of numeric params")
        context = f"entry {index} ({period}, {origin}, {stream}/{kind}/{level}/{operation})"
        product = None
        key = None
        if kind == "an" and level in ANALYSIS_LEVELS and operation == "mean" and stream in ("dame", "moda"):
            product = "daily-means-analysis" if stream == "dame" else "monthly-means-analysis"
            key = "AN_" + level.upper()
        elif kind == "fc" and level == "sfc":
            product, key = {
                ("dame", "mean"): ("daily-means-forecast", "FC_SFC_IN"),
                ("dame", "min_max"): ("daily-minmax", "FC_SFC_MM"),
                ("moda", "min_max"): ("monthly-minmax", "FC_SFC_MM"),
                ("dame", "sum"): ("daily-sums", "FC_ACC"),
                ("moda", "mean_of_daily_sums"): ("monthly-sums", "FC_ACC"),
            }.get((stream, operation), (None, None))
        if product is None:
            warnings.append(f"Skipped unsupported {context}, params: {', '.join(map(str, raw_params))}")
            continue
        params = []
        for raw in raw_params:
            param = str(raw)
            if product in MINMAX_PARAMS and param not in MINMAX_PARAMS[product]:
                warnings.append(f"Skipped unsupported parameter {param} in {context}")
                continue
            if kind == "an":
                if param in REMAPPED_SOURCE_IDS:
                    warnings.append(f"Skipped analysis archive parameter {param} in {context}: it is remapped on archive")
                    continue
                param = ARCHIVE_TO_SOURCE.get(param, param)
            if param not in params:
                params.append(param)
        if params:
            product_params = plan.setdefault(period, {}).setdefault(origin, {}).setdefault(product, {})
            target = product_params.setdefault(key, [])
            target.extend(param for param in params if param not in target)
    return plan, warnings
