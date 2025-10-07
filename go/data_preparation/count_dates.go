// Go script to count the files tar ball files for each stream in CARRA
// It creates a file periods.txt as well as prints the information on the screen.
// This is to be used to run the sqlite conversion

package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	fmt.Println("=== Starting CARRA Date Counter ===")
	fmt.Println()
	
	var previousPeriods map[string]string

	// Check if periods_prev.txt exists
	fmt.Println("Checking for previous periods file (periods_prev.txt)...")
	if _, err := os.Stat("periods_prev.txt"); err == nil {
		// periods_prev.txt exists, so read its contents
		fmt.Println("✓ Found periods_prev.txt - loading previous periods...")
		previousPeriods = make(map[string]string)
		file, err := os.Open("periods_prev.txt")
		if err != nil {
			log.Fatalf("Error opening periods_prev.txt: %v", err)
		}
		defer file.Close()

		scanner := bufio.NewScanner(file)
		lineCount := 0
		for scanner.Scan() {
			line := scanner.Text()
			fields := strings.Fields(line)
			if len(fields) == 3 {
				stream := fields[0]
				endDate := fields[2] // Assuming the third field is the previous end date
				previousPeriods[stream] = endDate
				lineCount++
			}
		}
		if err := scanner.Err(); err != nil {
			log.Fatalf("Error reading periods_prev.txt: %v", err)
		}
		fmt.Printf("✓ Loaded %d previous period(s) from periods_prev.txt\n", lineCount)
	} else if os.IsNotExist(err) {
		// periods_prev.txt doesn't exist
		fmt.Println("✗ No periods_prev.txt found - creating a new periods.txt without previous data")
	} else {
		// Some other error occurred while checking for the file
		log.Fatalf("Error checking periods_prev.txt: %v", err)
	}
	fmt.Println()

	streams := []string{
		"carra_NE_TU",
		"carra_IGB_TU",
	}

	fmt.Printf("Processing %d stream(s)...\n", len(streams))
	fmt.Println()

	// Create or open a file to write the new periods to
	fmt.Println("Creating output file: periods.txt")
	file, err := os.Create("periods.txt")
	if err != nil {
		log.Fatalf("Error creating file: %v", err)
	}
	defer file.Close() // Ensure file is closed at the end
	writer := bufio.NewWriter(file) // Create a buffered writer

	for streamIdx, stream := range streams {
		fmt.Printf("[%d/%d] Processing stream: %s\n", streamIdx+1, len(streams), stream)
		var dates []string

		// Get list of files using filepath.Glob
		searchPath := fmt.Sprintf("/ec/res4/scratch/nhx/hm_home/%s/archive/extract/*.tar.gz", stream)
		fmt.Printf("  → Searching for files in: %s\n", searchPath)
		files, err := filepath.Glob(searchPath)
		if err != nil {
			log.Println("Error executing command:", err)
			continue
		}

		fmt.Printf("  → Found %d tar.gz file(s)\n", len(files))

		// Extract dates from filenames
		// Extract dates from filenames
		fmt.Println("  → Extracting dates from filenames...")
		for _, file := range files {
			base := filepath.Base(file)
			filename := strings.TrimSuffix(base, ".tar.gz")
			
			// Expected format: vfldcarra_NE{YYYYMMDDHH}.tar.gz or vfldcarra_IGB{YYYYMMDDHH}.tar.gz
			// Extract the short stream identifier (NE or IGB) from the full stream name
			var shortPrefix string
			if strings.Contains(stream, "_NE_") {
				shortPrefix = "vfldcarra_NE"
			} else if strings.Contains(stream, "_IGB_") {
				shortPrefix = "vfldcarra_IGB"
			} else {
				fmt.Printf("    ⚠ Unknown stream type: %s\n", stream)
				continue
			}
			
			if strings.HasPrefix(filename, shortPrefix) && len(filename) >= len(shortPrefix)+10 {
				// Extract the 10-character date (YYYYMMDDHH) after the prefix
				date := filename[len(shortPrefix) : len(shortPrefix)+10]
				dates = append(dates, date)
				fmt.Printf("    • %s → date: %s\n", base, date)
			} else {
				fmt.Printf("    ⚠ Skipping file with unexpected format: %s\n", base)
			}
		}



		// Sort and get unique dates
		sort.Strings(dates)
		fmt.Printf("  → Extracted %d date(s)\n", len(dates))
		
		if len(dates) > 0 {
			startDate := dates[0] + "00"
			endDate := dates[len(dates)-1] + "23"

			fmt.Printf("  → Date range: %s to %s\n", startDate, endDate)

			// Initialize the line that will be written to periods.txt
			var outputLine string

			if previousPeriods != nil {
				// Check if we have a previous period for this stream
				if prevEndDate, exists := previousPeriods[stream]; exists {
					// Use the previous end date as the second column
					fmt.Printf("  → Using previous end date: %s\n", prevEndDate)
					outputLine = fmt.Sprintf("%s %s %s", stream, prevEndDate, endDate)
				} else {
					// No previous period available, leave it blank or set to default
					fmt.Println("  → No previous period found for this stream, using start date")
					outputLine = fmt.Sprintf("%s %s %s", stream, startDate, endDate)
				}
			} else {
				// No previous periods, just write start and end dates
				fmt.Println("  → Using start and end dates (no previous periods file)")
				outputLine = fmt.Sprintf("%s %s %s", stream, startDate, endDate)
			}

			// Write the period to the new file
			fmt.Printf("  → Writing to periods.txt: %s\n", outputLine)
			_, err := writer.WriteString(outputLine + "\n")
			if err != nil {
				log.Fatalf("Error writing to file: %v", err)
			}
			fmt.Println("  ✓ Stream processed successfully")
		} else {
			fmt.Println("  ✗ No dates found for this stream")
		}
		fmt.Println()
	}

	// Flush any remaining data in the buffer to the file
	writer.Flush()

	fmt.Println("=== Processing Complete ===")
	fmt.Println("✓ New periods have been written to periods.txt")
}
