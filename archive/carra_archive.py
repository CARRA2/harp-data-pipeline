#!/usr/bin/env python3
"""
MARS Archive Script for CARRA-TU Climate Means
Combines functionality from archive_data_for_nhx_correct.sh with selective processing
Supports specific day selection for daily archiving
"""

import argparse
import subprocess
import sys
import os
from datetime import datetime, timedelta
import calendar

class CARRAArchiver:
    def __init__(self):
        # Load environment variables (equivalent to sourcing env.sh)
        self.setup_environment()
        
        # Define parameter mappings from env.sh
        self.parameters = {
            'an': {
                'hl': "10/54/130/157/246/247/3031",
                'pl': "60/75/76/129/130/131/132/157/246/247/3014/260028/260238/260257",
                'sol': "260199/260644",
                'sfc': "33/34/134/151/165/166/167/207/235/3020/3073/3074/3075/228141/228164/260057/260107/260108/260242/260260/260289/174096/260001/228032/235244/260651/31/263006/260650",
                'ml': "75/76/130/131/132/133/246/247/260028/260155/260257"
            },
            'fc': {
                'sfc_mm': "49/201/202/260646/260647",
                'sfc_in': "260015/78/79/260648/260509",
                'sfc_acc': "228228/235015/260645/174008/260430/260259/235072/146/147/235019/235071/47/260264/176/169/210/177/175/211/178/179/235017/235018"
            }
        }
        
        # Level counts
        self.level_counts = {
            'ml': 65,
            'pl': 23,
            'hl': 11,
            'sol': 2
        }

    def setup_environment(self):
        """Setup environment variables"""
        self.mars_database = os.getenv('MARS_DATABASE', 'marser')
        self.sbu_account = os.getenv('SBU_CARRA_MEANS', 'c3srra')
        self.means_output = os.getenv('MEANS_OUTPUT', '/ec/res4/scratch/nhd/mars-pull/backlog')
        # Load required modules
        try:
            subprocess.run('source /home/nhx/scr/carra_means/archive/load_eccodes.sh', shell=True, check=True)
        except:
            # Fallback to direct module load
            subprocess.run('module load ecmwf-toolbox', shell=True, check=True)

    def get_max_day_in_month(self, year, month):
        """Get the maximum day in a given month"""
        return calendar.monthrange(year, month)[1]

    def parse_days(self, days_list, year, month):
        """Parse days list supporting ranges (e.g., ['01', '05-10', '15'])"""
        days = set()
        max_day = self.get_max_day_in_month(year, month)
        
        for item in days_list:
            if '-' in item:
                # Handle range (e.g., '05-10')
                try:
                    start, end = map(int, item.split('-'))
                    for d in range(start, end + 1):
                        if 1 <= d <= max_day:
                            days.add(f"{d:02d}")
                        else:
                            print(f"Warning: Day {d} is invalid for {year}-{month:02d}")
                except ValueError:
                    print(f"Warning: Invalid range format '{item}'. Use format like '05-10'")
            else:
                # Handle single day
                try:
                    d = int(item)
                    if 1 <= d <= max_day:
                        days.add(f"{d:02d}")
                    else:
                        print(f"Warning: Day {d} is invalid for {year}-{month:02d}")
                except ValueError:
                    print(f"Warning: Invalid day format '{item}'. Use numeric format")
        
        return sorted(list(days))

    def generate_date_range(self, period, frequency, specific_days=None):
        """Generate date range based on period, frequency, and optional specific days"""
        year = int(period[:4])
        month = int(period[4:6])
        
        if frequency == 'monthly':
            return [f"{period}01"]
        elif frequency == 'daily':
            if specific_days:
                # Use specific days provided
                return [f"{period}{day}" for day in specific_days]
            else:
                # Use all days in month
                max_day = self.get_max_day_in_month(year, month)
                return [f"{period}{day:02d}" for day in range(1, max_day + 1)]
        else:
            raise ValueError("Frequency must be 'monthly' or 'daily'")

    def get_work_directory(self, origin, period):
        """Get working directory path"""
        year = period[:4]
        month = period[4:6]
        return f"{self.means_output}/{origin}/{year}/{month}"

    def change_headers(self, period, origin):
        """Change headers using existing scripts"""
        head_scr = "/home/nhd/scripts/carra/carra_means/bashscripts/rules_correct_files"
        
        print("Changing all headers")
        
        try:
            # Process monthly scripts
            for script_dir in os.listdir(head_scr):
                if script_dir.startswith('mon'):
                    script_path = os.path.join(head_scr, script_dir)
                    if os.path.isdir(script_path):
                        original_dir = os.getcwd()
                        os.chdir(script_path)
                        ksh_files = [f for f in os.listdir('.') if f.endswith('.ksh')]
                        if ksh_files:
                            subprocess.run([f'./{ksh_files[0]}', period, origin], check=True)
                        os.chdir(original_dir)
            
            # Process daily scripts
            for script_dir in os.listdir(head_scr):
                if script_dir.startswith('dai'):
                    script_path = os.path.join(head_scr, script_dir)
                    if os.path.isdir(script_path):
                        original_dir = os.getcwd()
                        os.chdir(script_path)
                        ksh_files = [f for f in os.listdir('.') if f.endswith('.ksh')]
                        if ksh_files:
                            subprocess.run([f'./{ksh_files[0]}', period, origin], check=True)
                        os.chdir(original_dir)
            
            print("Header changes completed successfully")
        except Exception as e:
            print(f"Error changing headers: {e}")
            raise

    def count_fields(self, file_path, ltype=""):
        """Count fields in GRIB file and return parameters, levels, and expected count"""
        try:
            print(f"Processing file: {file_path}")
            
            # Get parameters
            result = subprocess.run(f'grib_ls -p param "{file_path}"', 
                                  shell=True, capture_output=True, text=True, check=True)
            params = sorted(set(line.strip() for line in result.stdout.split('\n') 
                              if line.strip() and not any(x in line for x in ['messages', 'grib2', 'para'])))
            #import pdb
            #pdb.set_trace()
            params_str = '/'.join(params)
            
            # For surface files, skip level detection or set to empty
            if ltype == "sfc":
                levels_str = ""
            else:
                # Get levels for non-surface files
                result = subprocess.run(f'grib_ls -p level "{file_path}"', 
                                      shell=True, capture_output=True, text=True, check=True)
                levels = sorted(set(line.strip() for line in result.stdout.split('\n') 
                                  if line.strip() and not any(x in line for x in ['messages', 'grib2', 'lev'])))
                levels_str = '/'.join(levels)
                #import pdb
                #pdb.set_trace()
            
            # Get expected count
            result = subprocess.run(f'module load ecmwf-toolbox && grib_count "{file_path}"', 
                                  shell=True, capture_output=True, text=True, check=True)
            expected = int(result.stdout.strip())
            
            return params_str, levels_str, expected
        except Exception as e:
            print(f"Error counting fields in {file_path}: {e}")
            return "", "", 0

    def create_mars_script(self, file_path, date, origin, ftype, ltype, stream, 
                          time="0000", step="0", params=None, levels=None, expected=None):
        """Create and execute MARS archive script"""
        
        if params is None or levels is None or expected is None:
            params, levels, expected = self.count_fields(file_path, ltype)
        #import pdb
        #pdb.set_trace()
        # Ensure we have the absolute path
        abs_file_path = os.path.abspath(file_path)
        
        # Handle empty step for accumulated data
        step_line = f"    STEP    = {step}," if step else ""
        
        # Handle LEVELIST - omit for surface files or when levels is empty
        levelist_line = ""
        if ltype != "sfc" and levels:
            levelist_line = f"    LEVELIST   = {levels},"
        
        # Build MARS script with proper escaping
        mars_script = f'''archive,source="{abs_file_path}",database={self.mars_database},
    DATE    = {date},
    TIME    = {time},
    ORIGIN    = {origin},{step_line}
{levelist_line}
    PARAM    = {params},
    EXPVER    = prod,
    CLASS    = RR,
    LEVTYPE    = {ltype},
    TYPE    = {ftype},
    STREAM    = {stream},
    EXPECT    = {expected}
'''
        
        print(f"Archiving {ftype} with {ltype} doing {params} {levels} in {os.path.basename(file_path)}")
        print(f"Full file path: {abs_file_path}")
        
        # Debug: print the MARS script
        print("MARS script:")
        print(mars_script)
        print("=" * 50)
        
        # Execute MARS command
        try:
            process = subprocess.Popen(['mars'], stdin=subprocess.PIPE, text=True)
            stdout, stderr = process.communicate(input=mars_script)
            
            if process.returncode != 0:
                print(f"MARS command failed with return code {process.returncode}")
                if stderr:
                    print(f"STDERR: {stderr}")
                return False
            
            return True
        except Exception as e:
            print(f"Error executing MARS command: {e}")
            return False

    def archive_data(self, period, origin, frequency, ftype, ltype, data_type=None, specific_days=None):
        """Main archiving function"""
        work_dir = self.get_work_directory(origin, period)
        dates = self.generate_date_range(period, frequency, specific_days)
        
        if not os.path.exists(work_dir):
            print(f"Error: Work directory {work_dir} does not exist")
            return False
        
        original_dir = os.getcwd()
        os.chdir(work_dir)
        
        try:
            # Determine stream based on frequency
            stream = "MODA" if frequency == "monthly" else "DAME"
            
            success_count = 0
            total_count = len(dates)
            
            for date in dates:
                if frequency == "monthly":
                    file_name = f"monthly_{data_type}_{origin}_{ftype}_{ltype}_{period}_new.grib2"
                    actual_date = f"{period}01"
                else:
                    file_name = f"daily_{data_type}_{origin}_{ftype}_{ltype}_{date}_new.grib2"
                    actual_date = date
                
                # Full file path
                file_path = os.path.join(work_dir, file_name)
                
                # Handle special cases
                if data_type == "minmax":
                    # Handle minmax files (split into parts)
                    date_part = date if frequency == 'daily' else period
                    file1_name = f"49_{frequency}_minmax_{origin}_{ftype}_{ltype}_{date_part}_new_part1.grib2"
                    file2_name = f"others_{frequency}_minmax_{origin}_{ftype}_{ltype}_{date_part}_new_part2.grib2"
                    file1_path = os.path.join(work_dir, file1_name)
                    file2_path = os.path.join(work_dir, file2_name)
                    
                    # Archive part 1 (parameter 49)
                    if os.path.exists(file1_path):
                        if self.create_mars_script(file1_path, actual_date, origin, ftype, ltype, stream,
                                              time="0000", step="3", params="49", levels="", expected=1):
                            success_count += 0.5
                    else:
                        print(f"Warning: File {file1_name} not found")
                    
                    # Archive part 2 (other parameters)
                    if os.path.exists(file2_path):
                        if self.create_mars_script(file2_path, actual_date, origin, ftype, ltype, stream,
                                              time="0000", step="3", params="202/201/260646/260647", levels="", expected=4):
                            success_count += 0.5
                    else:
                        print(f"Warning: File {file2_name} not found")
                
                elif data_type == "sum":
                    # Handle daily sums
                    if os.path.exists(file_path):
                        if self.create_mars_script(file_path, actual_date, origin, ftype, ltype, stream,
                                              time="1200", step="18"):
                            success_count += 1
                    else:
                        print(f"Warning: File {file_name} not found")
                
                elif data_type == "accum" and frequency == "monthly":
                    # Handle monthly accumulated
                    if os.path.exists(file_path):
                        if self.create_mars_script(file_path, actual_date, origin, ftype, ltype, stream,
                                              time="1200", step=""):
                            success_count += 1
                    else:
                        print(f"Warning: File {file_name} not found")
                
                elif ftype == "an":
                    # Handle analysis files
                    time_val = "0000"
                    step_val = "0"
                    
                    if ltype == "sfc":
                        # Use predefined parameters for surface analysis
                        params = self.parameters['an']['sfc']
                        if os.path.exists(file_path):
                            _, levels, expected = self.count_fields(file_path, ltype)
                            if self.create_mars_script(file_path, actual_date, origin, ftype, ltype, stream,
                                                  time=time_val, step=step_val, params=params, 
                                                  levels=levels, expected=expected):
                                success_count += 1
                        else:
                            print(f"Warning: File {file_name} not found")
                    else:
                        # Use automatic parameter detection for other levels
                        if os.path.exists(file_path):
                            if self.create_mars_script(file_path, actual_date, origin, ftype, ltype, stream,
                                                  time=time_val, step=step_val):
                                success_count += 1
                        else:
                            print(f"Warning: File {file_name} not found")
                
                elif ftype == "fc":
                    # Handle forecast files
                    time_val = "2100" if data_type == "mean" else "0000"
                    step_val = "3"
                    
                    if os.path.exists(file_path):
                        if self.create_mars_script(file_path, actual_date, origin, ftype, ltype, stream,
                                              time=time_val, step=step_val):
                            success_count += 1
                    else:
                        print(f"Warning: File {file_name} not found")
            
            print(f"\nArchiving summary: {success_count}/{total_count} files processed successfully")
            return success_count == total_count
            
        finally:
            os.chdir(original_dir)

def main():
    parser = argparse.ArgumentParser(description='Flexible CARRA MARS Archive Tool')
    parser.add_argument('period', help='Period in YYYYMM format')
    parser.add_argument('origin', choices=['no-ar-ce', 'no-ar-cw'], help='Origin')
    parser.add_argument('--frequency', choices=['daily', 'monthly'], required=True,
                       help='Frequency of means to archive')
    parser.add_argument('--ftype', choices=['an', 'fc'], required=True,
                       help='File type (analysis or forecast)')
    parser.add_argument('--ltype', choices=['sfc', 'pl', 'ml', 'hl', 'sol'], required=True,
                       help='Level type')
    parser.add_argument('--data-type', choices=['mean', 'sum', 'minmax', 'accum'],
                       default='mean', help='Type of data processing')
    parser.add_argument('--days', nargs='+', 
                       help='Specific days or ranges for daily frequency (e.g., 01 02 05-10 15)')
    parser.add_argument('--change-headers', action='store_true',
                       help='Change headers before archiving')
    parser.add_argument('--dry-run', action='store_true',
                       help='Show what would be done without executing')
    
    args = parser.parse_args()
    
    # Validate arguments
    if args.ftype == 'an' and args.data_type in ['sum', 'minmax', 'accum']:
        print("Error: Analysis files don't support sum, minmax, or accum data types")
        sys.exit(1)
    
    if args.ftype == 'fc' and args.ltype != 'sfc':
        print("Error: Forecast files are only available for surface level")
        sys.exit(1)
    
    if args.days and args.frequency != 'daily':
        print("Error: --days option can only be used with --frequency daily")
        sys.exit(1)
    
    # Parse specific days if provided
    specific_days = None
    if args.days and args.frequency == 'daily':
        year = int(args.period[:4])
        month = int(args.period[4:6])
        archiver = CARRAArchiver()  # Create instance to use parse_days method
        specific_days = archiver.parse_days(args.days, year, month)
        if not specific_days:
            print("Error: No valid days specified")
            sys.exit(1)
        print(f"Selected days: {', '.join(specific_days)}")
    
    archiver = CARRAArchiver()
    
    print(f"Processing {args.frequency} {args.data_type} for {args.ftype}/{args.ltype}")
    print(f"Period: {args.period}, Origin: {args.origin}")
    
    if specific_days:
        print(f"Days: {', '.join(specific_days)}")
    
    if args.dry_run:
        print("DRY RUN - No actual archiving will be performed")
        # Show what files would be processed
        dates = archiver.generate_date_range(args.period, args.frequency, specific_days)
        work_dir = archiver.get_work_directory(args.origin, args.period)
        print(f"Work directory: {work_dir}")
        print(f"Files to process: {len(dates)}")
        for date in dates[:5]:  # Show first 5 as example
            if args.frequency == "monthly":
                file_name = f"monthly_{args.data_type}_{args.origin}_{args.ftype}_{args.ltype}_{args.period}_new.grib2"
            else:
                file_name = f"daily_{args.data_type}_{args.origin}_{args.ftype}_{args.ltype}_{date}_new.grib2"
            file_path = os.path.join(work_dir, file_name)
            print(f"  - {file_path}")
        if len(dates) > 5:
            print(f"  ... and {len(dates) - 5} more files")
        return
    
    try:
        # Change headers if requested
        if args.change_headers:
            archiver.change_headers(args.period, args.origin)
        
        # Archive data
        success = archiver.archive_data(args.period, args.origin, args.frequency, 
                                      args.ftype, args.ltype, args.data_type, specific_days)
        
        if success:
            print("Archiving completed successfully")
        else:
            print("Archiving completed with some errors")
            sys.exit(1)
        
    except Exception as e:
        print(f"Error during archiving: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
