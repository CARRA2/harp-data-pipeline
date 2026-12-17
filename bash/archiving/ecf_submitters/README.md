# Selected ecFlow suites

`bin/submit_ecf.py` builds and submits a selective suite directly with the
ecFlow Python bindings. It uses the existing ecFlow task templates and scripts.
Python, PyYAML and the ecFlow Python bindings must be available in the execution
environment; load the appropriate site modules before running it.

For example, generate a definition without contacting the server:

```bash
python bin/submit_ecf.py --period-start 200701 --period-end 200712 \
  --daily-means-an --monthly-means-an --params-sfc 167 \
  --max-period-batches 2 --dbase marsscratch --expver 0002 \
  --dry-run --output-def selected.def
```

Omit `--dry-run` to save a definition and load, suspend, begin and resume the
suite on the server. `--force` replaces an existing suite. Configure the
server with `--ecf-host` and `--ecf-port`, or `ECF_HOST` and `ECF_PORT`.
Set `--ecfproj-lib` to the absolute project directory as seen by both the
ecFlow server and its jobs if it differs from the submitter's local path.
For example:

```bash
--ecfproj-lib /perm/fab0/projects/carra2/harp-data-pipeline/bash/archiving/ecf_submitters
```

The same value can be set as `ecfproj_lib` in the submission YAML or under
`suite_defaults` in `bin/job_selections.yaml`. The directory must also be
accessible from the submission machine; local checks cannot guarantee that the
server can access it. Existing suites retain their original paths and must be
updated or replaced separately.

Set `MEANS_TOOLS_DIR` or use `--means-tools-dir` to point to a directory
containing `utils.sh` and executable `grib_mean.x`.

Parameter sets and scheduler defaults are in `bin/job_selections.yaml`.
A separate submission YAML file can be supplied with `--from-yaml`, for example:

```yaml
period: '200701'
processing: [daily-means-analysis, monthly-means-analysis]
parameter_overrides:
  an-sfc: '167'
dbase: marsscratch
expver: '0002'
```

CLI values override submission YAML values. Custom HL/PL/ML/SFC parameters
restrict analysis tasks to those levels unless `--param-levels` is given. The
SOL parameter override sets the suite variable but does not select a SOL task.
Run `python bin/submit_ecf.py --help` for the available options. Timed suites
are not supported.

Analysis daily-mean tasks pass their resolved parameter lists, experiment
version, output directory and tools directory explicitly to the level scripts.
The scripts load runtime modules and source only `utils.sh`; they do not load
`env.sh`, parameter configuration or the legacy project header. The SOL
parameter list defaults to `260199/260644` and can be overridden with
`--params-sol` or `an-sol` in submission YAML. Effective SFC settings are
logged before MARS staging. SOL remains outside the selective submitter's
default level selection; its template uses the suite parameter when scheduled.
Set `--means-output` or `means_output` in submission YAML or `suite_defaults`
to choose the shared processing output and daily-analysis archive input directory.
Otherwise it is captured at submission
as `$SCRATCH/mars-pull/carra2`; without either setting submission fails for
an analysis daily or monthly task, or a selected daily-analysis archive task.
Other processing and archive tasks still use their old shell configuration, so keep
their output paths consistent if running them together. Existing suites must be
replaced to receive the new explicit arguments. Direct daily-mean calls with
`YYYYMM ORIGIN [DAY_START DAY_END]` must also supply `--params`, `--expver`,
`--output-dir` and `--means-tools-dir`; invalid inputs abort before contacting MARS.

The monthly SFC task uses the same one-module-setup/one-utility-source approach.
It receives `--output-dir`, `--means-tools-dir` and `--min-days` explicitly and
logs their effective values. Set `--min-monthly-days` or `min_monthly_days` in
submission YAML or `suite_defaults` to control the minimum available days
(default: 27). Legacy calls without flags retain shell configuration.
The monthly task averages the existing combined daily SFC files; it does not
select parameters or query MARS. Parameter selection happens in the daily task.

The daily-analysis archive script also accepts explicit inputs and sources only
`utils.sh`. The selected archive task passes database, experiment version,
selected levels and their parameter lists from the suite. It reads from the
same resolved `means_output` directory as the SFC processing tasks, ignoring
legacy `MEANS_OUTPUT_FAC2`. Archive temporary files also use that directory.
Parameter header mappings (for example `260649` to `263006`) are
unchanged, and MARS failures abort the task.

Other archive scripts remain unchanged, so mixed archive tasks still need the
legacy project header for those scripts. Calls to `archive_daily_mean_an.sh`
without flags retain the legacy setup.
