import json
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import argparse
import os
from collections import defaultdict
import calendar
import datetime

def create_daily_dashboard(data_file, output_dir, output_file):
    """
    Generates interactive HTML dashboards with monthly calendar heatmaps 
    showing daily data completeness.
    """
    if not os.path.exists(data_file):
        print(f"Error: Data file not found at {data_file}", file=sys.stderr)
        return

    with open(data_file, 'r') as f:
        try:
            data = json.load(f)
        except json.JSONDecodeError:
            print(f"Error: Could not decode JSON from {data_file}", file=sys.stderr)
            return

    # Group data by domain
    domain_data = defaultdict(list)
    for record in data:
        domain_data[record['domain']].append(record)

    if not os.path.exists(output_dir):
        os.makedirs(output_dir)

    for domain, records in domain_data.items():
        print(f"Processing domain: {domain}")

        # Sort records by period
        records = sorted(records, key=lambda r: r['period'])
        
        num_months = len(records)
        if num_months == 0:
            continue

        # Create subplots for each month
        fig = make_subplots(
            rows=num_months,
            cols=1,
            subplot_titles=[f"{r['period'][:4]}-{r['period'][4:]}" for r in records],
            vertical_spacing=0.05
        )

        for i, record in enumerate(records):
            year = int(record['period'][:4])
            month = int(record['period'][4:])
            
            # --- Process monthly (moda) data ---
            moda_missing_info = []
            for template, details in record.get('templates', {}).items():
                if details.get('stream') == 'moda':
                    short_template = template.replace("mars_request_", "").replace("_levels", "").replace("_", "/")
                    template_info = []
                    if 'missing_params' in details:
                        param_list = ", ".join(details['missing_params'])
                        template_info.append(f"Missing Params: {param_list}")
                    if 'missing_levels' in details:
                        levels_details = "".join([f"<li>Param {p}: {', '.join(l)}</li>" for p, l in details['missing_levels'].items()])
                        levels_html = f"<details><summary>Missing Levels</summary><ul>{levels_details}</ul></details>"
                        template_info.append(levels_html)
                    
                    if template_info:
                        moda_missing_info.append(f"<b>{short_template}</b>: {' | '.join(template_info)}")

            subplot_title = f"<b>{calendar.month_name[month]} {year}</b>"
            if moda_missing_info:
                subplot_title += "<br><i>Monthly Missing (moda):</i><br>" + "<br>".join(moda_missing_info)
            fig.layout.annotations[i].update(text=subplot_title)


            # --- Process daily (dame) data ---
            daily_missing_details = defaultdict(list)
            for template, details in record.get('templates', {}).items():
                if details.get('stream') == 'dame' and 'missing_days' in details:
                    for day_str, day_info in details['missing_days'].items():
                        day = datetime.datetime.strptime(day_str, "%Y-%m-%d").day
                        short_template = template.replace("mars_request_", "")
                        
                        missing_parts = []
                        if "missing_params" in day_info:
                            missing_parts.append(f"Params: {', '.join(day_info['missing_params'])}")
                        if "missing_levels" in day_info:
                            levels_details = "".join([f"<li>Param {p}: {', '.join(l)}</li>" for p, l in day_info['missing_levels'].items()])
                            levels_html = f"<details><summary>Levels</summary><ul>{levels_details}</ul></details>"
                            missing_parts.append(levels_html)
                        
                        if missing_parts:
                            daily_missing_details[day].append(
                                f"<b>{short_template}</b>: {' '.join(missing_parts)}"
                            )

            # --- Create Calendar Data ---
            cal = calendar.Calendar(firstweekday=0) # Monday=0
            month_dates = cal.monthdatescalendar(year, month)
            
            z = [] # Completeness value
            hover_text = []
            week_labels = []

            for week_num, week in enumerate(month_dates):
                z_week = []
                hover_text_week = []
                for day_date in week:
                    if day_date.month != month:
                        z_week.append(-1) # Not in month
                        hover_text_week.append("")
                    else:
                        day_num = day_date.day
                        if day_num in daily_missing_details:
                            z_week.append(0) # Incomplete
                            missing_list = "".join(daily_missing_details[day_num]).replace("_","/").replace("_levels","")
                            hover_text_week.append(f"<b>{day_date}</b><br><b>Status: Incomplete </b>{missing_list} ")
                        else:
                            z_week.append(1) # Complete
                            hover_text_week.append(f"<b>{day_date}</b><br><b>Status: Complete </b>")
                z.append(z_week)
                hover_text.append(hover_text_week)
                week_labels.append(f"Week {week_num + 1}")

            fig.add_trace(go.Heatmap(
                z=z,
                x=['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'],
                y=week_labels,
                text=hover_text,
                hovertemplate='%{text}<extra></extra>',
                colorscale=[[0, 'rgb(211,211,211)'], [0.5, 'rgb(255, 160, 122)'], [1, 'rgb(144, 238, 144)']],
                showscale=False,
                xgap=1, ygap=1
            ), row=i + 1, col=1)
            
            # Add day numbers on top of the heatmap cells
            annotations = []
            for week_idx, week in enumerate(month_dates):
                for day_idx, day_date in enumerate(week):
                    if day_date.month == month:
                        annotations.append(dict(
                            text=str(day_date.day),
                            x=['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'][day_idx],
                            y=week_labels[week_idx],
                            xref=f'x{i+1}',
                            yref=f'y{i+1}',
                            showarrow=False,
                            font=dict(color='black', size=10)
                        ))
            fig.update_layout(annotations=fig.layout.annotations + tuple(annotations))


        fig.update_layout(
            title_text=f'Daily Data Completeness Dashboard for Domain: {domain}',
            height=350 * num_months, # Adjust height based on number of months
            showlegend=False
        )
        fig.update_yaxes(autorange="reversed")


        output_path = os.path.join(output_dir, output_file) #f"dashboard_{domain}.html")
        fig.write_html(output_path)
        print(f"Dashboard for domain '{domain}' saved to {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create interactive daily completeness dashboards.")
    parser.add_argument("--data-file", default="completeness_data.json", help="Input JSON data file.")
    parser.add_argument("--output-dir", default="dashboards", help="Directory to save dashboard HTML files.")
    parser.add_argument("--output-file", default="dashboards", help="Directory to save dashboard HTML files.")
    args = parser.parse_args()
    create_daily_dashboard(args.data_file, args.output_dir,args.output_file)
