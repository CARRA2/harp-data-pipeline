#!/usr/bin/env bash
#SBATCH --mem-per-cpu=16GB
#SBATCH --time=00:30:00
#SBATCH --error=log_means_daily.%j.err
#SBATCH --output=log_means_daily.%j.out

# Set ECF environment variables
export ECF_PORT=3141
export ECF_HOST="ecflow-gen-${USER}-001"
export NBATCH='4'

# File paths
LAST_ARCHIVAL_FILE="last_archival_done.txt"
#PERIODS_FILE="../../../go/data_preparation/periods.txt"
PERIODS_FILE="periods.txt"
BACKUP_FILE="${LAST_ARCHIVAL_FILE}.backup"

# Trigger configuration
ENABLE_25TH_TRIGGER=true  # Set to false to disable 25th-of-month trigger


# Function to parse timestamp (YYYYMMDDHH) to epoch seconds
parse_timestamp() {
    local timestamp="$1"
    # Extract YYYYMMDDHH (first 10 characters)
    local ts="${timestamp:0:10}"
    date -d "${ts:0:8} ${ts:8:2}:00:00" +%s 2>/dev/null
}

# Function to get period (YYYYMM) from timestamp
get_period_from_timestamp() {
    local timestamp="$1"
    echo "${timestamp:0:6}"
}

# Function to add months to a period (YYYYMM format)
add_one_month() {
    local period="$1"
    local year="${period:0:4}"
    local month="${period:4:2}"

    # Add one month
    month=$((10#$month + 1))
    if [ $month -gt 12 ]; then
        month=1
        year=$((year + 1))
    fi

    printf "%04d%02d" "$year" "$month"
}

# Function to calculate days difference between two dates
days_difference() {
    local timestamp_epoch="$1"
    local period="$2"

    # Convert period (YYYYMM) to epoch (first day of the month)
    local period_date="${period:0:4}-${period:4:2}-01"
    local period_epoch=$(date -d "$period_date" +%s)

    # Calculate difference in days
    echo $(( (timestamp_epoch - period_epoch) / 86400 ))
}

# Read last archival file into associative array
declare -A last_archived
while read -r stream period; do
    last_archived["$stream"]="$period"
done < "$LAST_ARCHIVAL_FILE"

# Read current states from periods.txt into associative array
declare -A current_states
while read -r stream _ timestamp _; do
    current_states["$stream"]="$timestamp"
done < "$PERIODS_FILE"

# Create backup
cp "$LAST_ARCHIVAL_FILE" "$BACKUP_FILE"

# Check each stream
for stream in "${!last_archived[@]}"; do
    # Skip if stream not in current states
    if [ -z "${current_states[$stream]}" ]; then
        continue
    fi

    last_period="${last_archived[$stream]}"
    current_timestamp="${current_states[$stream]}"

    # Convert current timestamp to epoch
    current_epoch=$(parse_timestamp "$current_timestamp")
    if [ -z "$current_epoch" ]; then
        echo "Error parsing timestamp for $stream: $current_timestamp"
        continue
    fi

    # Get current period from timestamp
    current_period=$(get_period_from_timestamp "$current_timestamp")
    # Calculate days difference
    days_diff=$(days_difference "$current_epoch" "$last_period")

    # Check if today is the 25th (if enabled)
    today_is_25th=false
    if [ "$ENABLE_25TH_TRIGGER" = "true" ] && [ "$(date +%d)" = "25" ]; then
        today_is_25th=true
    fi

    # Check if we need to process (at least 32 days have passed OR today is the 25th)
    if [ "$days_diff" -ge 32 ] || [ "$today_is_25th" = "true" ]; then
        # Calculate next period (one month after last_period)
        next_period=$(add_one_month "$last_period")

        echo "Processing $stream for $next_period, since last processed was $last_period (currently on $current_timestamp)"

        next_period=$(add_one_month "$last_period")

        echo "Processing $stream for $next_period, since last processed was $last_period (currently on $current_timestamp)"

        # Set environment variables
        export CARRA_PERIOD="$next_period"
        export EXP="carra_means_${next_period}"

        # Run ecfproj_start directly (logic from run.sh)
        echo "Running standard suite"
        ./ecfproj_start -f -s "$next_period" -c means -e "means_${next_period}"

        # Check if successful
        if [ $? -eq 0 ]; then
            # Update last_archival_done.txt for this stream
            awk -v stream="$stream" -v period="$next_period" \
                '$1 == stream {$2 = period} 1' \
                "$LAST_ARCHIVAL_FILE" > "${LAST_ARCHIVAL_FILE}.tmp"
            mv "${LAST_ARCHIVAL_FILE}.tmp" "$LAST_ARCHIVAL_FILE"
            echo "Updated last_archival_done.txt for $stream with period $next_period"
        else
            echo "Processing failed for $stream, restoring from backup"
            cp "$BACKUP_FILE" "$LAST_ARCHIVAL_FILE"
            exit 1
        fi
    else
        echo "Doing nothing for $stream. Last processed was $last_period (currently on $current_timestamp)"
    fi
done

# Clean up backup file on success
#rm -f "$BACKUP_FILE"
