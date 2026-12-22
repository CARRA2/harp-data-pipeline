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

Use `--all` to select all seven supported processing types, for example
`python bin/submit_ecf.py --period 200701 --all --dry-run`. It overrides
processing selections in submission YAML. Monthly forecast means and SOL
analysis are not supported by this submitter. Analysis level and parameter
selection options still apply.

For each period and stream, selected processing tasks are grouped into
`daily` and `monthly` families, with separate product tasks in `archive`.
Each archive task waits for its own processing tasks, including in daily-only
suites. Daily HL/ML/PL analysis archiving merges the selected per-parameter
files in its temporary work directory; all selected files must exist.
Existing suites must be replaced to use the new task structure.

Omit `--dry-run` to save a definition and load, suspend, begin and resume the
suite on the server. Use `--suspended` (or `suspended: true` in submission
YAML) to leave it suspended for inspection:

```bash
python bin/submit_ecf.py --period 200701 --all --suspended
```

Resume it in ecFlowUI or with `ecflow_client --resume=/carra2_selected_200701`
when ready. The suite's default status is also suspended, so beginning or
requeuing the suite later can suspend it again. `--dry-run` does not submit
the suite, even when combined with `--suspended`.

`--force` replaces an existing suite; it does not stop jobs already running
from the previous suite. Configure the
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

### Worklist-driven suites

Use a JSON worklist instead of selecting processing and parameters manually:

```bash
python bin/submit_ecf.py --worklist ../../../gaps_no-ar-cw_2022.json \
  --period-range 202201:202203 --dry-run --output-def worklist.def
```

The worklist is a list of objects with `period`, `origin`, `stream`, `type`,
`levtype`, `processing`, and a nonempty `params` list. Each period and origin
gets only its listed supported products and parameters. `--period`,
`--period-range`, `--period-start` and `--period-end` filter the worklist;
start and end can also be used independently. `--streams` filters origins.
Omit these filters to use all supported worklist entries. The path can also
be supplied as `worklist` in submission YAML; CLI settings override YAML.

Unsupported products and min/max parameters are skipped with warnings. SOL
analysis and monthly forecast means remain unsupported. Archive parameter
IDs `235244` and `263006` are translated to processing IDs `173` and `260649`;
those source IDs themselves are skipped in worklists because archiving remaps
them. Submission fails when no supported entries match. Worklist mode cannot
be combined with CLI processing selections or parameter/level overrides.

If daily and monthly worklist entries request different parameters for the
same product and level, the daily task processes their union; each archive
task retains its own requested selection. A monthly task without the matching
daily task reads existing daily files. Monthly SFC analysis requires every
available daily input to contain its requested parameters, and still requires
the configured minimum number of days. Review warnings and the definition
before submitting; `--suspended` can be used to inspect a submitted suite.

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
daily analysis, forecast, min/max or sums tasks, monthly analysis, min/max or
sums tasks, or a selected daily-analysis archive task.
Daily forecast mean, min/max and accumulated-sum tasks also receive their
parameters, experiment version, output directory and tools directory explicitly
from ecFlow. Their scripts no longer source `env.sh` or project configuration.
Direct calls must supply `--params`, `--expver`, `--output-dir` and
`--means-tools-dir`; the sum script retains its optional positional parameter
and day range. Replace existing suites to supply the new variables.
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
The monthly task averages existing combined daily SFC files and does not query
MARS. In worklist mode it checks and filters the result to the requested
parameters; otherwise parameter selection happens in the daily task.

The monthly HL, ML and PL analysis tasks receive their level-specific parameter
list, output directory and tools directory explicitly from ecFlow. They load
runtime modules and source only `utils.sh`, without `env.sh` or the legacy
project header. Direct calls require `--params`, `--output-dir` and
`--means-tools-dir`. These tasks do not query MARS and continue to require all
days of the month. Replace existing suites to receive these arguments.

Monthly forecast means, forecast min/max and accumulated-sum tasks also receive
their output and tools directories explicitly. Min/max and sums additionally
receive their parameter lists; monthly min/max defaults to `201/202` unless
forecast surface parameters were explicitly selected. The forecast mean retains
its existing filter for `78`, `79` and `260648`. Direct calls to these scripts
must supply the same options as their ecFlow templates. The sums task also
passes the explicit output directory to its precipitation-correction step.
Existing suites need replacing to receive the new task arguments.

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
