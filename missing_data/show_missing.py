#!/usr/bin/env python
import json
import argparse
import pandas as pd
from datetime import datetime

def find_missing_data(data_file, start_date_str, end_date_str, output_file=None, domain_filter=None):
    """
    Parses the JSON data, filters it by date and domain, and outputs the missing data.
    """
    try:
        with open(data_file, 'r') as f:
            data = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError) as e:
        print(f"Error reading or parsing data file {data_file}: {e}")
        return

    start_date = datetime.strptime(start_date_str, "%Y%m%d")
    end_date = datetime.strptime(end_date_str, "%Y%m%d")

    missing_records = []

    for record in data:
        domain = record.get("domain")
        if domain_filter and domain != domain_filter:
            continue

        period_str = record.get("period")
        if not period_str:
            continue
        
        for template, details in record.get("templates", {}).items():
            if "missing_days" in details:
                for day_str, day_info in details["missing_days"].items():
                    day_date = datetime.strptime(day_str, "%Y-%m-%d")
                    if start_date <= day_date <= end_date:
                        # Missing parameters
                        if "missing_params" in day_info:
                            for param in day_info["missing_params"]:
                                missing_records.append({
                                    "date": day_str,
                                    "domain": domain,
                                    "template": template,
                                    "missing_item_type": "parameter",
                                    "parameter": param,
                                    "level": ""
                                })
                        # Missing levels
                        if "missing_levels" in day_info:
                            for param, levels in day_info["missing_levels"].items():
                                for level in levels:
                                    missing_records.append({
                                        "date": day_str,
                                        "domain": domain,
                                        "template": template,
                                        "missing_item_type": "level",
                                        "parameter": param,
                                        "level": level
                                    })

    if not missing_records:
        print("No missing data found for the specified period and domain.")
        return

    df = pd.DataFrame(missing_records)
    
    if output_file:
        df.to_csv(output_file, index=False)
        print(f"Missing data report saved to {output_file}")
    else:
        print(df.to_string())

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Find and report missing MARS data from a JSON file.")
    parser.add_argument("--data-file", default="completeness_data.json",
                        help="Input JSON data file (default: completeness_data.json).")
    parser.add_argument("--start-date", required=True,
                        help="Start date for the report in YYYYMMDD format.")
    parser.add_argument("--end-date", required=True,
                        help="End date for the report in YYYYMMDD format.")
    parser.add_argument("--output-file",
                        help="Optional. Path to save the output CSV file.")
    parser.add_argument("--domain",
                        help="Optional. Filter by a specific domain (e.g., no-ar-pa).")

    args = parser.parse_args()

    find_missing_data(args.data_file, args.start_date, args.end_date, args.output_file, args.domain)
