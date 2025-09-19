import os
import sys
import subprocess
from datetime import datetime
import calendar
import argparse
import re

def parse_params_from_template(template_content):
    """Extracts param values from a mars template."""
    params = set()
    for line in template_content.splitlines():
        line = line.strip()
        if line.startswith("param"):
            match = re.search(r'param\s*=\s*(.*)', line)
            if match:
                param_str = match.group(1).strip().rstrip(',')
                params.update(p for p in param_str.split('/') if p)
    return params

def parse_params_from_output(output):
    """Extracts param values from the mars command output."""
    params = set()
    lines = output.strip().splitlines()
    if not lines:
        return params

    header_index = -1
    for i, line in enumerate(lines):
        if "param" in line.split():
            header_index = i
            break
    
    if header_index == -1:
        print("Warning: 'param' column not found in mars output header.", file=sys.stderr)
        return params

    header = lines[header_index].split()
    try:
        param_index = header.index("param")
    except ValueError:
        print("Warning: 'param' column not found in mars output header.", file=sys.stderr)
        return params

    for line in lines[header_index + 1:]:
        parts = line.split()
        if len(parts) > param_index:
            params.add(parts[param_index])
    return params

def process_mars_requests(date_str, origin, report_file, template_dir = "mars_templates") :
    """
    Fills in the date and origin in mars templates, calls the mars command,
    and identifies missing parameters.
    """
    report_lines = []
    
    try:
        date = datetime.strptime(date_str, "%Y%m")
    except ValueError:
        print("Error: Period must be in YYYYMM format.", file=sys.stderr)
        sys.exit(1)

    #template_dir = "mars_templates"
    if not os.path.isdir(template_dir):
        print(f"Error: Directory '{template_dir}' not found.", file=sys.stderr)
        sys.exit(1)

    _, num_days = calendar.monthrange(date.year, date.month)
    start_date = f"{date.year}-{date.month:02d}-01"
    end_date = f"{date.year}-{date.month:02d}-{num_days}"
    date_range = f"{start_date}/to/{end_date}"

    for template_filename in os.listdir(template_dir):
        template_path = os.path.join(template_dir, template_filename)
        if not os.path.isfile(template_path):
            continue

        print(f"Processing template: {template_filename}")
        with open(template_path, "r") as f:
            template_content = f.read()

        expected_params = parse_params_from_template(template_content)
        if not expected_params:
            print(f"Warning: No 'param' definition found in {template_filename}")

        modified_content = template_content.replace("YYYY", str(date.year))
        modified_content = modified_content.replace("MM", f"{date.month:02d}")
        modified_content = modified_content.replace("PERIOD", date_range)
        modified_content = modified_content.replace("ORIGIN", origin)

        temp_filename = f"temp_{template_filename}"
        with open(temp_filename, "w") as f:
            f.write(modified_content)

        try:
            command = ["mars", temp_filename]
            print(f"Executing command: {' '.join(command)}")
            result = subprocess.run(
                command,
                capture_output=True,
                text=True,
                check=True
            )

            print("Mars command output:")
            print(result.stdout)

            actual_params = parse_params_from_output(result.stdout)
            missing_params = expected_params - actual_params

            if missing_params:
                missing_str = f"!!! Missing parameters for {template_filename}: {', '.join(sorted(missing_params))} !!!"
                print(f"\n{missing_str}\n")
                report_lines.append(missing_str)
            else:
                print(f"\n+++ All expected parameters found for {template_filename}. +++\n")

        except FileNotFoundError:
            print("Error: 'mars' command not found. Make sure it's in your PATH.", file=sys.stderr)
        except subprocess.CalledProcessError as e:
            print(f"Error executing mars command for {template_filename}:", file=sys.stderr)
            print(e.stderr, file=sys.stderr)
        finally:
            if os.path.exists(temp_filename):
                os.remove(temp_filename)
        print("-" * 40)

    if report_file and report_lines:
        with open(report_file, "w") as f:
            f.write(f"Missing Parameters Report for {date_str} and origin {origin}\n")
            f.write("=" * 40 + "\n")
            for line in report_lines:
                f.write(line + "\n")
        print(f"\nMissing parameters report saved to {report_file}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process MARS requests for a given date and origin.")
    parser.add_argument("--period", required=True, help="The period in YYYYMM format.")
    parser.add_argument("--origin", required=True, choices=['no-ar-ce', 'no-ar-cw','no-ar-pa'], help="The origin value.")
    parser.add_argument("--report-file", help="Path to the report file for missing parameters.")

    args = parser.parse_args()
    if args.origin == "no-ar-pa":
        print("CARRA2 templates")
        template_dir = "mars_templates_carra2"
    else:    
        print("CARRA1 templates")
        template_dir = "mars_templates_carra1"
    process_mars_requests(args.period, args.origin, args.report_file,template_dir)
