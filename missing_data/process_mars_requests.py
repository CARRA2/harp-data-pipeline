#!/usr/bin/env python
import os
import sys
import subprocess
from datetime import datetime
import calendar
import argparse
import re
import json

def parse_template_info(template_content):
    """Extracts param, levelist, and levtype values from a mars template."""
    params = set()
    levels = set()
    levtype = None
    for line in template_content.splitlines():
        line = line.strip()
        if line.startswith("param"):
            match = re.search(r'param\s*=\s*(.*)', line)
            if match:
                param_str = match.group(1).strip().rstrip(',')
                params.update(p for p in param_str.split('/') if p)
        elif line.startswith("levelist"):
            match = re.search(r'levelist\s*=\s*(.*)', line)
            if match:
                level_str = match.group(1).strip().rstrip(',')
                levels.update(l for l in level_str.split('/') if l)
        elif line.startswith("levtype"):
            match = re.search(r'levtype\s*=\s*(.*)', line)
            if match:
                levtype = match.group(1).strip().rstrip(',')
    return params, levels, levtype

def parse_output_info(output):
    """Extracts param values and their levels from the mars command output."""
    param_levels = {}
    lines = output.strip().splitlines()
    if not lines:
        return param_levels

    header_index = -1
    for i, line in enumerate(lines):
        if "param" in line.split():
            header_index = i
            break
    
    if header_index == -1:
        print("Warning: 'param' column not found in mars output header.", file=sys.stderr)
        return param_levels

    header = lines[header_index].split()
    try:
        param_index = header.index("param")
    except ValueError:
        print("Warning: 'param' column not found in mars output header.", file=sys.stderr)
        return param_levels

    level_index = -1
    if "levelist" in header:
        level_index = header.index("levelist")

    for line in lines[header_index + 1:]:
        parts = line.split()
        if len(parts) > param_index:
            param = parts[param_index]
            if param not in param_levels:
                param_levels[param] = set()
            
            if level_index != -1 and len(parts) > level_index:
                param_levels[param].add(parts[level_index])
                
    return param_levels

def run_mars_command(temp_filename):
    """Runs the mars command and returns the output."""
    try:
        command = ["mars", temp_filename]
        print(f"Executing command: {' '.join(command)}")
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True
        )
        return result.stdout
    except FileNotFoundError:
        print("Error: 'mars' command not found. Make sure it's in your PATH.", file=sys.stderr)
        return None
    except subprocess.CalledProcessError as e:
        print(f"Error executing mars command for {temp_filename}:", file=sys.stderr)
        print(e.stderr, file=sys.stderr)
        return None

def process_mars_requests(date_str, origin, template_dir="mars_templates"):
    """
    Fills in the date and origin in mars templates, calls the mars command,
    and identifies missing parameters, returning a structured dictionary.
    """
    try:
        date = datetime.strptime(date_str, "%Y%m")
    except ValueError:
        print("Error: Period must be in YYYYMM format.", file=sys.stderr)
        sys.exit(1)

    if not os.path.isdir(template_dir):
        print(f"Error: Directory '{template_dir}' not found.", file=sys.stderr)
        sys.exit(1)

    results = {
        "domain": origin,
        "period": date_str,
        "templates": {}
    }

    _, num_days_in_month = calendar.monthrange(date.year, date.month)

    for template_filename in sorted(os.listdir(template_dir)):
        template_path = os.path.join(template_dir, template_filename)
        if not os.path.isfile(template_path):
            continue

        print(f"Processing template: {template_filename}")
        with open(template_path, "r") as f:
            template_content = f.read()

        expected_params, expected_levels, levtype = parse_template_info(template_content)
        if not expected_params:
            print(f"Warning: No 'param' definition found in {template_filename}")

        template_results = {}

        if "dame" in template_filename:
            template_results["stream"] = "dame"
            missing_info = {}
            for day in range(1, num_days_in_month + 1):
                day_str = f"{date.year}-{date.month:02d}-{day:02d}"
                print(f"  - Checking date: {day_str}")
                
                modified_content = template_content.replace("YYYY", str(date.year))
                modified_content = modified_content.replace("MM", f"{date.month:02d}")
                modified_content = modified_content.replace("PERIOD", day_str)
                modified_content = modified_content.replace("ORIGIN", origin)

                temp_filename = f"temp_{template_filename}_{origin}_{date_str}"
                with open(temp_filename, "w") as f:
                    f.write(modified_content)
                
                output = run_mars_command(temp_filename)
                if output is not None:
                    actual_param_levels = parse_output_info(output)
                    actual_params = set(actual_param_levels.keys())
                    missing_params = expected_params - actual_params
                    
                    day_missing_info = {}
                    if missing_params:
                        day_missing_info["missing_params"] = sorted(list(missing_params))

                    if levtype in ['hl', 'pl', 'ml']:
                        missing_levels = {}
                        for param, actual_levels in actual_param_levels.items():
                            if param in expected_params:
                                missing = expected_levels - actual_levels
                                if missing:
                                    missing_levels[param] = sorted(list(missing))
                        if missing_levels:
                            day_missing_info["missing_levels"] = missing_levels
                    
                    if day_missing_info:
                        missing_info[day_str] = day_missing_info
                
                if os.path.exists(temp_filename):
                    os.remove(temp_filename)

            if missing_info:
                template_results["missing_days"] = missing_info

        elif "moda" in template_filename:
            template_results["stream"] = "moda"
            start_date = f"{date.year}-{date.month:02d}-01"
            end_date = f"{date.year}-{date.month:02d}-{num_days_in_month}"
            date_range = f"{start_date}/to/{end_date}"

            modified_content = template_content.replace("YYYY", str(date.year))
            modified_content = modified_content.replace("MM", f"{date.month:02d}")
            modified_content = modified_content.replace("PERIOD", date_range)
            modified_content = modified_content.replace("ORIGIN", origin)

            #temp_filename = f"temp_{template_filename}"
            temp_filename = f"temp_{template_filename}_{origin}_{date_str}"
            with open(temp_filename, "w") as f:
                f.write(modified_content)

            output = run_mars_command(temp_filename)
            if output is not None:
                actual_param_levels = parse_output_info(output)
                actual_params = set(actual_param_levels.keys())
                missing_params = expected_params - actual_params
                
                if missing_params:
                    template_results["missing_params"] = sorted(list(missing_params))

                if levtype in ['hl', 'pl', 'ml']:
                    missing_levels = {}
                    for param, actual_levels in actual_param_levels.items():
                        if param in expected_params:
                            missing = expected_levels - actual_levels
                            if missing:
                                missing_levels[param] = sorted(list(missing))
                    if missing_levels:
                        template_results["missing_levels"] = missing_levels

            if os.path.exists(temp_filename):
                os.remove(temp_filename)
        
        else:
            print(f"Skipping template with unknown stream type: {template_filename}")
            continue

        if "missing_days" in template_results or "missing_params" in template_results or "missing_levels" in template_results:
            results["templates"][template_filename] = template_results
        
        print("-" * 40)

    return results

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process MARS requests for a given date and origin and output to JSON.")
    parser.add_argument("--period", required=True, help="The period in YYYYMM format.")
    parser.add_argument("--origin", required=True, choices=['no-ar-ce', 'no-ar-cw','no-ar-pa'], help="The origin value.")
    parser.add_argument("--output-file", default="completeness_data.json", help="Path to the output JSON file.")

    args = parser.parse_args()
    
    if args.origin == "no-ar-pa":
        print("CARRA2 templates")
        template_dir = "mars_templates_carra2"
    else:    
        print("CARRA1 templates")
        template_dir = "mars_templates_carra1"
        
    result_data = process_mars_requests(args.period, args.origin, template_dir)

    all_data = []
    if os.path.exists(args.output_file):
        with open(args.output_file, "r") as f:
            try:
                all_data = json.load(f)
            except json.JSONDecodeError:
                print(f"Warning: Could not decode JSON from {args.output_file}. Starting fresh.", file=sys.stderr)
                all_data = []

    # Check if data for this period and origin already exists and update it
    found_index = -1
    for i, item in enumerate(all_data):
        if item.get("period") == args.period and item.get("domain") == args.origin:
            found_index = i
            break
    
    if found_index != -1:
        all_data[found_index] = result_data
        print(f"Updated data for period {args.period} and origin {args.origin} in {args.output_file}")
    else:
        all_data.append(result_data)
        print(f"Added new data for period {args.period} and origin {args.origin} to {args.output_file}")

    with open(args.output_file, "w") as f:
        json.dump(all_data, f, indent=4, sort_keys=True)
