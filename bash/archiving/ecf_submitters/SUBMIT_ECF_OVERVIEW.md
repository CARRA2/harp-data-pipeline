# Scripts reached by `submit_ecf.py`

This overview traces [bin/submit_ecf.py](bin/submit_ecf.py) in this checkout,
including the ecFlow templates and scripts it can invoke. "Reached" means that
the code path is created or invoked for some valid selection, not that every
run executes it successfully. `--dry-run` builds a definition but does not
submit jobs; `--suspended` submits the suite without starting its tasks. A
different `--ecfproj-lib` can point at different template and script versions.

The inventory of scripts not reached is limited to `ecf_submitters/bin` and
the adjacent `archive_submitters` directory; it is not an inventory of the
entire repository. Tests, configuration files and ecFlow templates are
identified separately.

## Submission and shared dependencies

The submitter imports [config_loader.py](bin/config_loader.py) and
[parameter_manager.py](bin/parameter_manager.py), and
[worklist.py](bin/worklist.py) for worklist-driven selections. It reads
[job_selections.yaml](bin/job_selections.yaml), resolves settings, and creates
one family per selected month and stream, with `daily`, `monthly` and
`archive` subfamilies as needed. At actual submission it also checks
for `utils.sh` and `grib_mean.x` in the configured means-tools directory.
The checkout contains [utils.sh](../../../bin/utils.sh) and
[grib_mean.x](../../../bin/grib_mean.x), but the configured directory can
point elsewhere.

The jobs use [head.h](share/ecf/head.h), [tail.h](share/ecf/tail.h) and a
scheduler header; the ML daily task specifically uses
[sbatch.means_ml.h](share/ecf/sbatch.means_ml.h). Some tasks also use
[ecfprojhead.h](share/ecf/ecfprojhead.h) and legacy shell configuration.
External commands include MARS, ecCodes tools, ecFlow and site modules.

## Processing tasks

Each row is created only when the corresponding option is selected. Analysis
tasks are created for the selected levels among `hl`, `pl`, `sfc`, and `ml`;
the default is all four, unless analysis parameter overrides or
`--param-levels` select a subset.

| Selection | ecFlow template | Script(s) invoked |
| --- | --- | --- |
| `--daily-means-an`, HL | [daily_mean_an_insta_hl.ecf](share/ecf/daily_mean_an_insta_hl.ecf) | [daily_mean_an_insta_hl.sh](bin/daily_mean_an_insta_hl.sh) |
| `--daily-means-an`, PL | [daily_mean_an_insta_pl.ecf](share/ecf/daily_mean_an_insta_pl.ecf) | [daily_mean_an_insta_pl.sh](bin/daily_mean_an_insta_pl.sh) |
| `--daily-means-an`, SFC | [daily_mean_an_insta_sfc.ecf](share/ecf/daily_mean_an_insta_sfc.ecf) | [daily_mean_an_insta_sfc.sh](bin/daily_mean_an_insta_sfc.sh) |
| `--daily-means-an`, ML | [daily_mean_an_insta_ml.ecf](share/ecf/daily_mean_an_insta_ml.ecf) | [daily_mean_an_insta_ml.sh](bin/daily_mean_an_insta_ml.sh) |
| `--daily-means-fc` | [daily_mean_fc_sfc.ecf](share/ecf/daily_mean_fc_sfc.ecf) | [daily_mean_fc_sfc.sh](bin/daily_mean_fc_sfc.sh), then [confirm_daily_means.sh](bin/confirm_daily_means.sh) |
| `--daily-minmax` | [daily_minmax_fc_sfc.ecf](share/ecf/daily_minmax_fc_sfc.ecf) | [daily_minmax_fc_sfc.sh](bin/daily_minmax_fc_sfc.sh), then [confirm_daily_means.sh](bin/confirm_daily_means.sh) |
| `--daily-sums` | `daily_sum_fc_sfc_batch<N>.ecf`; see [batch template](share/ecf/daily_sum_fc_sfc_batch_template.ecf) | [daily_sum_fc_accum_sfc.sh](bin/daily_sum_fc_accum_sfc.sh), once per parameter in each batch |
| `--monthly-means-an`, HL | [monthly_means_an_insta_HL.ecf](share/ecf/monthly_means_an_insta_HL.ecf) | [monthly_means_an_insta_HL.sh](bin/monthly_means_an_insta_HL.sh) |
| `--monthly-means-an`, PL | [monthly_means_an_insta_PL.ecf](share/ecf/monthly_means_an_insta_PL.ecf) | [monthly_means_an_insta_PL.sh](bin/monthly_means_an_insta_PL.sh) |
| `--monthly-means-an`, SFC | [monthly_means_an_insta_SFC.ecf](share/ecf/monthly_means_an_insta_SFC.ecf) | [monthly_means_an_insta_SFC.sh](bin/monthly_means_an_insta_SFC.sh) |
| `--monthly-means-an`, ML | [monthly_means_an_insta_ML.ecf](share/ecf/monthly_means_an_insta_ML.ecf) | [monthly_means_an_insta_ML.sh](bin/monthly_means_an_insta_ML.sh) |
| `--monthly-sums` | [monthly_means_of_daily_sums.ecf](share/ecf/monthly_means_of_daily_sums.ecf) | [monthly_means_of_daily_sums.sh](bin/monthly_means_of_daily_sums.sh); [correct_tp_values.sh](bin/correct_tp_values.sh) when parameter `228228` is selected |
| `--monthly-minmax` | [monthly_minmax.ecf](share/ecf/monthly_minmax.ecf) | [monthly_minmax.sh](bin/monthly_minmax.sh) |

Daily means check input GRIB values using
[grib_limit_checker.py](../config/grib_limit_checker.py) and
[daily_mean_limits.yaml](../config/daily_mean_limits.yaml). Monthly min/max
calls [calc_monthly_minmax.py](bin/calc_monthly_minmax.py); precipitation
correction calls [set_tp_to_zero.py](bin/set_tp_to_zero.py). The confirmation
calls in the daily **analysis** templates are commented out; forecast
confirmation is active.

Existing batch templates `daily_sum_fc_sfc_batch1.ecf` through
`daily_sum_fc_sfc_batch10.ecf` are used when their batch numbers are selected.
On actual submission, missing numbered templates are generated from the batch
template; existing ones are not overwritten. Dry runs do not generate them.

### Ordering and configuration

* Monthly analysis tasks wait for their matching daily analysis task **only
  when both are selected**. Monthly sums similarly wait for selected daily
  sum batches; monthly min/max waits for selected daily min/max. Monthly-only
  selections expect existing input files.
* Daily analysis, daily forecast, daily min/max, daily sums, monthly analysis,
  monthly sums and monthly min/max receive explicit arguments from their
  templates. Monthly HL, PL and ML receive their level-specific parameter lists,
  output directory and tools directory.
* Daily analysis templates assign `CARRA_PERIOD` from the ecFlow variable
  before using it, independently of the job's shell environment.
* Daily HL/PL/ML produce per-parameter files. Their respective monthly scripts
  also merge daily files, in addition to producing monthly means.

## Archiving

The submitter creates one archive task per selected processing type, including
daily-only selections. Each archive task waits for its matching processing
tasks rather than all selected processing. Daily analysis archiving merges
HL/ML/PL parameter files in its temporary work directory, without waiting for
monthly means. Missing selected parameter files abort the archive task.

| Selection | ecFlow template | Archive script |
| --- | --- | --- |
| `--daily-means-an` | [archive_daily_mean_an.ecf](share/ecf/archive_daily_mean_an.ecf) | [archive_daily_mean_an.sh](../archive_submitters/daily_mean_an/archive_daily_mean_an.sh) |
| `--daily-means-fc` | [archive_daily_mean_fc.ecf](share/ecf/archive_daily_mean_fc.ecf) | [archive_daily_mean_fc.sh](../archive_submitters/daily_mean_fc/archive_daily_mean_fc.sh) |
| `--daily-minmax` | [archive_daily_minmax_fc.ecf](share/ecf/archive_daily_minmax_fc.ecf) | [archive_daily_minmax_fc.sh](../archive_submitters/daily_minmax_fc/archive_daily_minmax_fc.sh) |
| `--daily-sums` | [archive_daily_sums_fc.ecf](share/ecf/archive_daily_sums_fc.ecf) | [archive_daily_sums_fc.sh](../archive_submitters/daily_sum_fc/archive_daily_sums_fc.sh) |
| `--monthly-means-an` | [archive_monthly_mean_an.ecf](share/ecf/archive_monthly_mean_an.ecf) | [archive_monthly_mean_an.sh](../archive_submitters/monthly_mean_an/archive_monthly_mean_an.sh) |
| `--monthly-minmax` | [archive_monthly_minmax_fc.ecf](share/ecf/archive_monthly_minmax_fc.ecf) | [archive_monthly_minmax_fc.sh](../archive_submitters/monthly_minmax_fc/archive_monthly_minmax_fc.sh) |
| `--monthly-sums` | [archive_monthly_daysum_fc.ecf](share/ecf/archive_monthly_daysum_fc.ecf) | [archive_monthly_daysum_fc.sh](../archive_submitters/monthly_daysum_fc/archive_monthly_daysum_fc.sh) |

The selected daily-analysis archive receives explicit settings. The other
archive scripts still source legacy configuration and the
[MARS override helper](../config/apply_mars_overrides.sh), and use GRIB
header rule files in their respective directories. Their paths and settings
should therefore be kept consistent with the explicitly configured jobs.

## Scripts in `bin` not reached

These are not invoked by `submit_ecf.py` or the task paths above. Some are
alternative entry points or utilities and can still be run independently.

* [calc_daily_minmax.py](bin/calc_daily_minmax.py)
* [check_submit_new_period.sh](bin/check_submit_new_period.sh)
* [clean_scratch.sh](bin/clean_scratch.sh)
* [create_suite.py](bin/create_suite.py)
* [daily_mean_an_insta_sol.sh](bin/daily_mean_an_insta_sol.sh)
* [ecfproj_start](bin/ecfproj_start)
* [master_submission_script.sh](bin/master_submission_script.sh)
* [monthly_means_an_insta.sh](bin/monthly_means_an_insta.sh)
* [monthly_means_fc_sfc.sh](bin/monthly_means_fc_sfc.sh)
* [run_new_period.py](bin/run_new_period.py)
* [submit_ecf_an_means.sh](bin/submit_ecf_an_means.sh)
* [submit_ecf_selected.sh](bin/submit_ecf_selected.sh)
* [submit_ecf_suite.sh](bin/submit_ecf_suite.sh)

The test files [conftest.py](bin/conftest.py),
[test_config_loader.py](bin/test_config_loader.py),
[test_integration.py](bin/test_integration.py),
[test_mars_expver.py](bin/test_mars_expver.py),
[test_parameter_manager.py](bin/test_parameter_manager.py), and
[test_submit_ecf.py](bin/test_submit_ecf.py) are also not invoked by the
submitter.

## Other archive scripts not reached

* [archive_monthly_mean_fc.sh](../archive_submitters/monthly_mean_fc/archive_monthly_mean_fc.sh)
* [submit_all_archival_scripts.sh](../archive_submitters/submit_all_archival_scripts.sh)
* [archive_daily_mean_an copy.sh](<../archive_submitters/daily_mean_an/archive_daily_mean_an copy.sh>)

## ecFlow templates not selected

The following existing templates are not created as tasks by `submit_ecf.py`:

* [archive_to_ecfs.ecf](share/ecf/archive_to_ecfs.ecf),
  [archive_to_marsscratch.ecf](share/ecf/archive_to_marsscratch.ecf),
  [archive_selected.ecf](share/ecf/archive_selected.ecf),
  [clean_scratch.ecf](share/ecf/clean_scratch.ecf), and
  [make_summary.ecf](share/ecf/make_summary.ecf).
* [daily_mean_an_sol.ecf](share/ecf/daily_mean_an_sol.ecf) and
  [daily_sum_fc_sfc.ecf](share/ecf/daily_sum_fc_sfc.ecf). The submitter uses
  numbered sum batches instead. It accepts a SOL parameter override but does
  not select SOL as an analysis level.
* [monthly_mean_an_hl.ecf](share/ecf/monthly_mean_an_hl.ecf),
  [monthly_mean_an_ml.ecf](share/ecf/monthly_mean_an_ml.ecf),
  [monthly_mean_an_pl.ecf](share/ecf/monthly_mean_an_pl.ecf),
  [monthly_mean_an_sfc.ecf](share/ecf/monthly_mean_an_sfc.ecf),
  [monthly_mean_an_sol.ecf](share/ecf/monthly_mean_an_sol.ecf), and
  [monthly_means_an_insta.ecf](share/ecf/monthly_means_an_insta.ecf).
  The selected submitter uses the level-specific
  `monthly_means_an_insta_<LEVEL>.ecf` templates instead.
* [monthly_mean_fc_sfc.ecf](share/ecf/monthly_mean_fc_sfc.ecf) and
  [monthly_mean_fc_accum.ecf](share/ecf/monthly_mean_fc_accum.ecf). There is
  no monthly forecast-mean processing option in this submitter, although a
  monthly forecast type appears in `job_selections.yaml`. The latter template
  references `monthly_means_insta_accum.sh`, which is not present in
  `ecf_submitters/bin`.

This is a static trace of the checkout, not a successful runtime test of the
ecFlow jobs.
