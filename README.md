# harp-data-pipeline for CARRA2

## MARS retrieval and archival

From `bash/archiving/retrieve_and_archive`, run
`sbatch fetch_and_prepare_for_archival_from_fac2.sh YYYYMM --expver EXPVER`
to override the experiment version for both retrieval and generated archival
requests. Omit `--expver` to use each YAML configuration's value. The
`submit_fetch.sh` and `submit_archival_prep.sh` scripts also accept the option
independently, as do `fetch_from_marsscr.py` and `archive_to_mars.py` after
their period, data directory and configuration arguments.

For the ecFlow means workflow, set `CARRA_MARS_EXPVER` when submitting the
suite, for example `CARRA_MARS_EXPVER=0001 ./submit_ecf_suite.sh 202001` from
`bash/archiving/ecf_submitters/bin`. The value is saved in the suite and used
for staging, retrieval and direct archival; it defaults to `prod`. The
selective submitter also accepts `--expver 0001`. Set the same variable when
running the daily or direct archival scripts independently. Use the same
expver with the separate retrieval-and-archive workflow when appropriate.
Direct archival uses the ecFlow suite variable `DBASE`, defaulting to `marser`.
Set `DBASE=marsscratch` when submitting a suite, or change `DBASE` in ecFlow
before the archival task runs. The selective submitter also accepts
`--dbase marsscratch`, which overrides the environment. Standalone direct
archival scripts also accept the `DBASE` environment variable. Existing suites
without it default to `marser`.
The separate retrieval-and-archive workflow uses its own YAML configuration.
Output paths are shared between experiment versions; use a clean or separate
output directory when processing the same period with a different expver.

The ecFlow means scripts and configuration are loaded from this checkout.
Set `MEANS_TOOLS_DIR` to a directory containing `utils.sh` and `grib_mean.x`
before submitting a suite; the directory is saved in the suite for its jobs.
For example:

```
export MEANS_TOOLS_DIR=/path/to/means-tools
./submit_ecf_selected.sh -p 202001 --daily-means-an --params-hl 54,130 --expver 0002
```

When any analysis parameter list is specified, only the specified analysis
levels are selected; otherwise all four levels use their configured defaults.
Timed selective suites are not available in this checkout.
To submit several months in one selective suite, use
`--period-start 202001 --period-end 202012`. Each month has its own family;
one month runs at a time by default. Use `--max-period-batches 2` to allow two
months concurrently. Single-month submissions with `--period` remain supported.
Existing ecFlow suites retain their saved paths and settings; replacing a suite
requires resubmission with `--force`.

Surface analysis daily means use one MARS retrieval for the requested date
range, then `grib_filter` splits the input by analysis date before processing.
The surface analysis monthly mean requires at least `MAXDAY_MMEANS` daily
files (27 by default) and averages the available days.

Daily mean jobs validate retrieved GRIB messages with
`bash/archiving/config/grib_limit_checker.py`, using the parameter limits in
`bash/archiving/config/daily_mean_limits.yaml`. Map each GRIB `paramId` to
its `min` and/or `max` value; omit an unset limit. Only listed
parameters are checked. Out-of-range values produce warnings; the retrieved
file and any existing daily mean for it are removed, and processing continues
with the next date or parameter. Errors reading the GRIB file or limits stop
the job without removing those files. The check requires the ecCodes Python
bindings and PyYAML.
