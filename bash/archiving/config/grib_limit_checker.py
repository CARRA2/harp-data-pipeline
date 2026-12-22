#!/usr/bin/env python3
"""Check configured limits in GRIB messages."""

import argparse
import math
from pathlib import Path

import eccodes
import yaml


class UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        self.flatten_mapping(node)
        mapping = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if isinstance(key, bool) or not isinstance(key, (int, str)):
                raise ValueError(f"{key_node.start_mark}: invalid mapping key {key!r}")
            if key in mapping:
                raise ValueError(f"{key_node.start_mark}: duplicate key {key!r}")
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


def load_limits(path):
    limits = {}
    with path.open() as config:
        data = yaml.load(config, Loader=UniqueKeyLoader)
    if data is None:
        return limits
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a mapping of paramIds to limits")
    for param_id, bounds in data.items():
        if type(param_id) is not int or param_id < 0:
            raise ValueError(f"{path}: invalid paramId {param_id!r}")
        if not isinstance(bounds, dict) or set(bounds) - {"min", "max"}:
            raise ValueError(f"{path}: invalid limits for paramId {param_id}")
        minimum, maximum = bounds.get("min"), bounds.get("max")
        for value in (minimum, maximum):
            if value is not None and (
                type(value) not in (int, float) or not math.isfinite(value)
            ):
                raise ValueError(f"{path}: invalid limit for paramId {param_id}: {value!r}")
        if (minimum is None and maximum is None) or (
            minimum is not None and maximum is not None and minimum > maximum
        ):
            raise ValueError(f"{path}: invalid limits for paramId {param_id}")
        limits[param_id] = (minimum, maximum)
    return limits


def check_file(path, limits):
    count = 0
    valid = True
    with path.open("rb") as grib:
        while True:
            message = eccodes.codes_grib_new_from_file(grib)
            if message is None:
                break
            count += 1
            try:
                param_id = eccodes.codes_get_long(message, "paramId")
                if param_id not in limits:
                    continue
                minimum, maximum = limits[param_id]
                for key, limit, compare, description in (
                    ("min", minimum, lambda value, bound: value < bound, "below"),
                    ("max", maximum, lambda value, bound: value > bound, "above"),
                ):
                    if limit is None:
                        continue
                    value = eccodes.codes_get_double(message, key)
                    if not math.isfinite(value):
                        raise ValueError(f"{path} message {count}: invalid {key} value {value}")
                    if compare(value, limit):
                        valid = False
                        print(
                            f"WARNING: {path} message {count} parameter {param_id} "
                            f"{key} {value} {description} {limit}"
                        )
            finally:
                eccodes.codes_release(message)
    if not count:
        raise ValueError(f"{path}: no GRIB messages found")
    return valid


def main():
    parser = argparse.ArgumentParser(description="Check configured limits in GRIB messages")
    parser.add_argument("grib_file", type=Path)
    args = parser.parse_args()
    limits = load_limits(Path(__file__).with_name("daily_mean_limits.yaml"))
    return 0 if check_file(args.grib_file, limits) else 3


if __name__ == "__main__":
    raise SystemExit(main())
