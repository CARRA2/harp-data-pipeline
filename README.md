# CARRA means backfill (means-backfill branch)

Scripts to fill gaps in the CARRA1 daily and monthly means archive, hardened
against silent failures and runnable by any team member. Branched from
`nhx-repair` of `dmidk/carra_means`.

## Status

| Part | State |
|------|-------|
| **AN monthly means** (analysis products, all level types) | Done. Values and GRIB headers identical to the archive for the surface parameters tested (201807 no-ar-cw). Upper-air levels use the same code but have not been compared yet. |
| **FC monthly means** (27 sfc forecast products) | Done. 26 identical to the archive or within 1 to 3 packing steps (201807 no-ar-cw). 147 differs at 2 of 1.36 million grid points (see Known issues). |
| Daily means (`dame`) | Not in scope yet. |
| Wind direction (`260260` sfc, `3031` hl) | Excluded: the existing means were averaged linearly, which is wrong near 0/360°. |
| `235244`, `263006` | Deferred: archived under a different paramId than their source (173, 260649); sourcing to be confirmed. |
| CARRA2 | Not started. |

Nothing has been archived to MARS with this pipeline yet.

## How it works

Means are filled **by period** (one month at a time, all parameters together),
because retrieval is bound by tape access. One command drives a period:

```bash
./bin/fill_period.sh PERIOD ORIGIN        # e.g. ./bin/fill_period.sh 199501 no-ar-cw
```

| Stage | What it does |
|-------|--------------|
| `gen` | Generates the stage, retrieve and cost scripts and the expected-count manifest. Checks the fetch list against the archive's product set (drift guard). |
| `guard` | Aborts if wind direction appears in a retrieve. |
| `cost` | `list, output=cost` precheck: field and tape counts without staging. |
| `fetch` | Three stage + retrieve pairs (SLURM jobs), each retrieve right after its stage; verifies field counts. |
| `means` | AN monthly means + template-8 header stamp (SLURM job). |
| `fcmeans` | The 27 FC monthly means, computed locally from the fetched inputs (SLURM job, minutes). |
| `archive` | **Generates** `archive_<period>_<origin>_as_nhx.sh`; nhx submits it. Only products in the product matrix are included. |

Progress goes to a shared ledger (`$FILLROOT/ledger.csv`), so work is resumable
and two people can't run the same period at once. Work directories live in the
owner's `$SCRATCH` and are group-readable, so nhx and colleagues read them
directly.

### Fetch layout (follows the ECMWF MARS team's advice)

Per month: three stage + retrieve pairs grouped by tape, stage broad
(`PARAM/STEP/TIME=ALL`), retrieve narrow, retrieve immediately after staging.

| Group | Stage | Retrieve |
|-------|-------|----------|
| 1 | HL/PL/ML, AN+FC | AN only (`AN_HL/PL/ML_<period>.grb`) |
| 2 | SFC, AN+FC, **from the day before the month** | `AN_SFC_<period>.grb`, plus the FC inputs `FC_ACC_SFC_<period>.grb` (23 params, 00/12 UTC runs, steps 6/12/18) and `FC_INSTA_SFC_<period>.grb` (4 params, all runs, step 3) |
| 3 | SOL, AN+FC | `AN_SOL_<period>.grb` |

No FC fields are retrieved for sol/pl/ml/hl: no FC monthly products exist there.

### AN monthly means

`calc_means_clean.py`: daily means over the 8 analysis times
(`grib_mean.x -k time,step`), then the monthly mean (`-k date`).
`stamp_monthly_mean_an.py` sets the monthly-mean product definition
(template 8, average, `lengthOfTimeRange = NDAYS*24-3`). Only parameters in the
product matrix are produced.

### FC monthly means

`calc_fc_means.py` reproduces the recipe from Carlos's production scripts,
without any MARS requests:

- **Accumulated (23 params: precipitation, fluxes, radiation).** Daily total
  00→24 UTC stitched from three forecast windows:
  `(D-1 12Z s18 − D-1 12Z s12) + (D 00Z s18 − D 00Z s06) + (D 12Z s12 − D 12Z s06)`.
  Monthly mean of the daily totals. Header: 3-range template 8 (average of
  accumulations). Negative values are set to 0 for total precipitation (228228)
  only, as in the archive.
- **Instantaneous (78, 79, 260648, 260509).** Daily mean of the 8 T+3 forecasts
  valid 00–21 UTC, then the monthly mean. Header: single-range template 8.

Intermediate fields are packed as the original chain packed them (24 bits;
`generatingProcessIdentifier=255` for accumulations), missing points are kept
where any input is missing in a daily sum, and averages follow `grib_mean.x`
(each point over the inputs present there). The header stamps live in
`calc_accum_means.py` and `calc_fc_insta_means.py`, which are kept as the
MARS-based reference implementation.

## The product matrix

`config/moda_products_carra1.tsv` lists every archived `stream=moda` product
(levtype, type, param), pulled from the live archive. It decides what the
pipeline produces and archives. Regenerate it with `bin/list_moda_products.sh`
if the archive's product set changes.

| levtype | AN products | FC products |
|---------|-------------|-------------|
| sfc | 28 | 27 (23 accumulated + 4 instantaneous) |
| sol | 2 | — |
| pl | 14 | — |
| ml | 11 | — |
| hl | 7 | — |

`gen_mars_fetch.py --products` fails loudly if the fetch config
(`mars_scr/arxiv_fields.yml`) and the matrix disagree; `fill_period.sh` always
passes it.

## Layout

```
bin/        fill_period.sh            driver
            means_calc.sbatch         AN means + stamp (SLURM)
            fc_means.sbatch           FC means (SLURM)
            validate_fc.sh            FC means vs archive (one MARS request)
            retrieve_moda_compare.sh  AN means vs archive
            list_moda_products.sh, retrieve_moda_official.sh, cost_moda_validate.sh
mars_scr/   gen_mars_fetch.py, arxiv_fields.yml
means_scr/  calc_means_clean.py, stamp_monthly_mean_an.py   AN
            calc_fc_means.py                                FC (production)
            calc_accum_means.py, calc_fc_insta_means.py     FC MARS-based reference + header stamps
src/        grib_mean.f90 -> grib_mean.x
config/     moda_products_carra1.tsv
tools/      assert_no_winddir.sh, exclude_winddir.py
docs/       runbook.md
```

## Prerequisites

- `module load ecmwf-toolbox python3` (MARS, eccodes command-line tools, and
  Python with `eccodes`, `numpy`, `pyyaml`).
- `grib_mean.x`: build once with `( cd src && ./compile_aa.sh )`.
- Archiving runs as **nhx**, the only account with write rights to `marser`.

## Validation

Against the official archive for a month whose means already exist:

- AN: `bin/retrieve_moda_compare.sh` then `grib_compare -P`; silent for the
  surface parameters tested (201807).
- FC: `bin/validate_fc.sh PERIOD ORIGIN`; per-parameter verdict (MATCH,
  ROUNDING, HEADER, DIFF) in minutes.

## Known issues

- **147 (latent heat flux), 201807:** the archive has 2 fewer non-missing grid
  points than our result (1,356,442 vs 1,356,444). Our result follows the
  documented recipe and matches the original MARS-based chain; the cause of the
  archive's 2 points is unknown. Values agree to rounding everywhere else.
- **Cost precheck unreliable when data is partly on disk.** If some fields of a
  request are already cached, `list, output=cost` seems to report only those, so
  counts can be far too low. The retrieve log is the authoritative count.
- **MARS/ECFS outages** stall stages in the server queue. Check
  https://status.ecmwf.int/ before submitting.
- **Daily means archive gaps** (e.g. no daily FC sums for 201807) mean
  validation months must have their monthly means archived; daily-level checks
  need a month like 202307.