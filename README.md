# CARRA means backfill (means-backfill branch)

Scripts to fill gaps in the CARRA1 daily (`dame`) and monthly (`moda`) means
archive, hardened against silent failures and runnable by any team member.
Branched from `nhx-repair` of `dmidk/carra_means`.

## Status

| Product | Stream | State |
|---------|--------|-------|
| AN monthly means, all levels | `moda an` | Validated (201807 surface; 199501 all level types: identical) |
| AN daily means, all levels | `dame an` | Validated (199501, all level types: identical) |
| FC monthly means: 23 accumulated + 4 instantaneous | `moda fc` | Validated (201807, 199501: identical or within rounding; 147 differs at 2 grid points, 260430 by up to 4 packing steps) |
| FC daily sums, 23 accumulated | `dame fc` | Validated (202307, 199501). **In production: 199501 filled.** |
| FC daily instantaneous, precipitation type | `dame fc` | Not built |
| FC min/max (49, 201, 202, 260646, 260647), daily and monthly | both | Not built |
| `260650` | both | Not built |
| Wind direction (`260260` sfc, `3031` hl) | both | Excluded: earlier means averaged linearly, wrong near 0/360° |
| `235244`, `263006` | both | Deferred: archived under another paramId than the source (173, 260649); to confirm with Carlos/Mats |
| Monthly precipitation type (`260015`) | `moda` | Not filled by decision: a monthly average of a category is not meaningful |
| CARRA2 | | Not started |

Rules: a daily AN mean needs all 8 analyses (00–21 UTC); a monthly mean (AN
and FC) needs at least 27 days. Headers keep
`numberOfMissingInStatisticalProcess = 0`, as in the archive.

Filled so far: **199501 no-ar-cw** (713 daily sums, archived and read back
identical).

Production: `bin/run_months.sh` fills whole months, all products, one pass
per month (runbook section 8).

## Running production

Three roles: a **filler** is any team member running a batch on their own
account; **SLURM** runs each month by itself; **nhx** is the only account
allowed to write to MARS.

### Setup (every session)

```bash
module load ecmwf-toolbox python3
export FILLROOT=$SCRATCH/mars-pull/carra1
export LEDGER=/perm/dnk8688/CARRA1/shared/ledger.csv     # the team's ledger
C=/perm/dnk8688/CARRA1/census_202611                     # the team's census copy
cd <your checkout of carra_means>
```

### The flow

```mermaid
flowchart TB
  subgraph S1["1. Plan and submit (filler)"]
    direction LR
    setup["Set up session<br/>FILLROOT, LEDGER, C"] --> claim["Pick and claim months<br/>worklist.py, claim_months.sh"]
    claim --> submit["Submit batch<br/>run_months.sh claimed.txt"]
  end
  subgraph S2["2. Each month in SLURM"]
    direction LR
    fetch["Fetch<br/>only blocks in needs.txt"] --> verify["Verify<br/>counts vs manifest"]
    verify --> compute["Compute<br/>AN means, FC sums/means"]
    compute --> finish["Finish<br/>archive script, inputs deleted"]
  end
  subgraph S3["3. Check, archive, confirm"]
    direction LR
    watch["Watch and spot-check<br/>runner_status.sh, validate_fc.sh"] --> archive["Archive (nhx)<br/>nhx_submit_ready.sh"]
    archive --> confirm["Confirm and clean up<br/>runner_status.sh --verify --cleanup"]
  end
  submit -- "jobs queued in lanes" --> fetch
  fetch -. "failed" .-> retry["Retry failed<br/>run_months.sh --retry-failed"]
  retry -.-> fetch
  finish -- "ready_for_nhx" --> watch
  ledger[("Shared ledger<br/>planned, running, done, verified")]
  claim -.-> ledger
  finish -.-> ledger
  confirm -.-> ledger

  classDef filler fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
  classDef slurm fill:#f3f4f6,stroke:#6b7280,color:#111827
  classDef nhx fill:#ffedd5,stroke:#ea580c,color:#7c2d12
  classDef shared fill:#dcfce7,stroke:#16a34a,color:#14532d
  class setup,claim,submit,watch,confirm,retry filler
  class fetch,verify,compute,finish slurm
  class archive nhx
  class ledger shared
```

Blue: filler. Gray: SLURM, by itself. Orange: nhx. Green: shared by the team.

1. **Plan** (filler): `bin/worklist.py` lists months with gaps;
   `bin/claim_months.sh` claims them in the shared ledger, either from that
   list or named directly (`claim_months.sh no-ar-ce 199605-199612`), and
   writes `$FILLROOT/claimed.txt`: every month you hold as planned.
2. **Submit** (filler): `bin/run_months.sh` queues each month's jobs, in lanes.
   SLURM allows 100 queued jobs per user (MaxSubmit), about 15 months: add
   `--max-jobs 90` and rerun the same command to top up as months finish
   (months already submitted are skipped).
3. **Each month in SLURM**: fetch only the blocks the month lacks (see
   `needs.txt` below) → verify field counts against the manifest → compute AN
   means per level type and FC sums/means → finish: write the archive script,
   delete the inputs, set `month.status` to `ready_for_nhx`.
   Logs are in `$FILLROOT/<origin>/<period>`.
4. **Check** (filler): `bin/runner_status.sh`, spot-check with `validate_fc.sh`;
   resubmit failures with `--retry-failed` (MARS or scratch incidents; nothing
   is lost).
5. **Archive** (nhx): `bin/nhx_submit_ready.sh` on the filler's `FILLROOT`.
   One request per month, MARS checked before and after.
6. **Confirm** (filler): `bin/runner_status.sh --verify --cleanup` marks the
   month `verified` in the ledger and deletes the products.

Archive within about 30 days: `$SCRATCH` files are purged after 30 days
without access.

Each month folder has a `needs.txt` the runner writes from the census, e.g.
for a month missing only FC daily sums:

```
blocks=fc_sfc_acc,fc_sfc_insta     # fetch blocks to stage and retrieve
levtypes=                          # AN level types to compute means for
fc=1                               # compute FC sums and means
```

### Several team accounts at once

| Step | In parallel? | How |
|------|--------------|-----|
| Fetch (MARS) | Yes, one shared MARS budget | MARS limits by request size, not by user: agree a team total of lanes (now 2) and split it, e.g. 1 lane each |
| Compute (SLURM) | Yes, freely | No MARS load; each filler's own account and scratch |
| Which months | Claimed in the shared ledger | `claim_months.sh` marks months `planned` under your name; the runner skips months someone else holds (unless `failed`) |
| Archive (nhx) | No, one account | nhx runs `nhx_submit_ready.sh` once per filler folder; at most 3 archive jobs in total |
| Census, code, ledger | Shared | Same repo version (tag); ledger folder writable by the team (group or ACL) |

Setting up the shared ledger once: runbook, "Several fillers: the shared
ledger".

### Commands to remember

| What | Command |
|------|---------|
| Plan | `python3 bin/worklist.py $C --origin no-ar-cw --first 199601 --last 199912 --out $FILLROOT/worklist.txt` |
| Claim | `bin/claim_months.sh $FILLROOT/worklist.txt --limit 100 --dry-run` (drop `--dry-run` to claim) |
| Claim specific months | `bin/claim_months.sh no-ar-ce 199602 199605-199612 --dry-run` (single periods or FIRST-LAST ranges) |
| Submit / top up | `bin/run_months.sh $FILLROOT/claimed.txt --census $C --lanes 2 --limit 1000 --max-jobs 90 --dry-run` (drop `--dry-run` to submit) |
| Retry failed | `bin/run_months.sh $FILLROOT/claimed.txt --census $C --retry-failed` |
| Runner status | `bin/runner_status.sh` |
| Team progress | `python3 bin/progress.py --census $C --years` (per year and per person) |
| My jobs | `squeue -u $USER -o "%.10i %.32j %.8T %.10M %R"` |
| Who holds what | `grep ",no-ar-ce," $LEDGER \| column -s, -t \| tail` |
| One month | `cd $FILLROOT/<origin>/<period>; cat needs.txt month.status fetch_counts.txt` |
| Its logs | `ls -t $FILLROOT/<origin>/<period> \| head` |
| Spot check | `bash bin/validate_fc.sh <period> <origin>` |
| Disk | `du -sh $FILLROOT/*/* \| sort -h \| tail` (scratch quota 50 TB) |
| Archive (nhx) | `bash <repo>/bin/nhx_submit_ready.sh <filler's FILLROOT> --dry-run`, then `--parallel 2` |
| Confirm | `bin/runner_status.sh --verify --cleanup` |

## How it works

The unit of work is **one month**. A month is filled in three steps:

1. **Find what is missing.** `mars_scr/find_gaps.py` lists, for every
   completeness template in `missing_data/mars_templates_carra1/`, what MARS has
   for the month and reports every missing field (per stream, type, level type,
   parameter, level and day).
2. **Fetch and compute.** Tape-optimised fetch, then the means.
3. **Archive only what is missing.** `mars_scr/gen_archive.py` asks MARS again,
   copies exactly the missing fields into source files and writes a script for
   nhx (the only account with write rights to `marser`). That script rechecks
   MARS before every request, skips anything that exists, and verifies each
   archive afterwards.

The completeness templates define what a complete month contains.

### The driver

```bash
./bin/fill_period.sh PERIOD ORIGIN        # e.g. ./bin/fill_period.sh 199501 no-ar-cw
```

| Stage | What it does |
|-------|--------------|
| `gen` | Generates stage, retrieve and cost scripts + expected-count manifest; checks the fetch list against the product matrix |
| `guard` | Aborts if wind direction appears in a retrieve |
| `cost` | `list, output=cost` precheck (unreliable if data is partly on disk) |
| `fetch` | Three stage → retrieve pairs, retrieve right after its stage; verifies counts |
| `means` | AN monthly means + header stamp (SLURM job) |
| `fcmeans` | 27 FC monthly means and 23 FC daily-sum files, computed locally (SLURM job, minutes) |
| `archive` | Runs `gen_archive.py`: nhx script for missing fields only |

Progress goes to `$FILLROOT/ledger.csv` (resumable; one person per period).
Work directories are in the owner's `$SCRATCH`, group-readable for nhx.

The driver currently fetches all three tape groups and computes all products,
even when only some are missing. For months where only the daily sums are
missing (most of the record from 1995), the runbook has a shorter sequence that
fetches only the surface group.

### Fetch layout (ECMWF MARS team's advice)

Per month: stage broad, retrieve narrow, retrieve right after staging, three
groups by tape.

| Group | Stage | Retrieve |
|-------|-------|----------|
| 1 | HL/PL/ML, AN+FC | `AN_HL/PL/ML_<period>.grb` |
| 2 | SFC, AN+FC, from the day before the month | `AN_SFC_<period>.grb`, `FC_ACC_SFC_<period>.grb` (23 params, 00/12 UTC, steps 6/12/18), `FC_INSTA_SFC_<period>.grb` (4 params, all runs, step 3) |
| 3 | SOL, AN+FC | `AN_SOL_<period>.grb` |

### How the products are computed

- **AN monthly** (`calc_means_clean.py`, `stamp_monthly_mean_an.py`): daily
  means over the 8 analysis times, then the monthly mean; template 8, average.
- **FC accumulated** (`calc_fc_means.py`): daily total 00→24 UTC from three
  forecast windows,
  `(D-1 12Z s18 − D-1 12Z s12) + (D 00Z s18 − D 00Z s06) + (D 12Z s12 − D 12Z s06)`.
  Daily sums get a 2-range template 8; the monthly mean of the daily sums gets
  a 3-range template 8. Monthly total precipitation (228228) has negatives set
  to 0, as in the archive; daily sums are not clipped (nor is the archive's).
- **FC instantaneous** (`calc_fc_means.py`): daily mean of the 8 T+3 forecasts
  valid 00–21 UTC, then the monthly mean; single-range template 8.

Packing, missing points and averaging reproduce the original chain exactly
(24 bits, `generatingProcessIdentifier=255` for accumulations, a point is
missing in a daily sum if any input is missing there, averages over the inputs
present at each point). Header stamps live in `calc_accum_means.py` and
`calc_fc_insta_means.py`, which also remain as the MARS-based reference.

### Archive request keys (from production)

| Product | DATE | TIME | STEP |
|---------|------|------|------|
| Monthly AN | 1st of month | 0000 | 0 |
| Monthly FC accumulated | 1st of month | 1200 | – |
| Monthly FC instantaneous | 1st of month | 2100 | 3 |
| Daily FC sums | each day | 1200 | 18 |

From `archive/archive_data_for_nhx_correct.sh`. The existence checks list
without TIME/STEP, so a field indexed under other values still counts as
existing.

## Layout

```
bin/        fill_period.sh            driver (one month, all groups)
            run_months.sh             production: whole months in lanes (fetch, compute, archive script)
            month_verify.sbatch       per month: field counts after the fetch
            month_finish.sbatch       per month: archive script, input cleanup, status
            worklist.py               months with gaps we can fill, from the census
            runner_status.sh          state of each month; --verify, --cleanup
            run_surface_fc.sh, fc_month.sbatch   superseded surface-FC-only runner
            nhx_submit_ready.sh       nhx: submit ready archive scripts
            census.sbatch, census_summary.py   gap census over the whole record
            means_calc.sbatch         AN means + stamp (SLURM)
            fc_means.sbatch           FC monthly means + daily sums (SLURM)
            validate_fc.sh            FC monthly means vs archive
            validate_fc_daily.py      FC daily sums vs archive
            retrieve_moda_compare.sh  AN monthly means vs archive
            list_moda_products.sh, retrieve_moda_official.sh, cost_moda_validate.sh
mars_scr/   find_gaps.py              what is missing for a month
            gen_archive.py            nhx archive script, missing fields only
            gen_mars_fetch.py, arxiv_fields.yml
means_scr/  calc_means_clean.py, stamp_monthly_mean_an.py   AN
            calc_fc_means.py                                FC (production)
            calc_accum_means.py, calc_fc_insta_means.py     FC header stamps + MARS-based reference
missing_data/mars_templates_carra1/   completeness templates (= definition of a complete month)
config/     moda_products_carra1.tsv  product matrix (fetch drift guard)
src/        grib_mean.f90 -> grib_mean.x
tools/      assert_no_winddir.sh, exclude_winddir.py
docs/       runbook.md
```

## Prerequisites

- `module load ecmwf-toolbox python3` (MARS, eccodes tools, Python with
  `eccodes`, `numpy`, `pyyaml`).
- `grib_mean.x`: `( cd src && ./compile_aa.sh )`.
- Archiving runs as **nhx**.

## Validation

On a month whose products are archived:

- FC monthly: `bin/validate_fc.sh 201807 no-ar-cw`
- FC daily sums: `python3 bin/validate_fc_daily.py 202307 no-ar-cw`
- AN monthly: `bin/retrieve_moda_compare.sh` + `grib_compare -P`

After archiving a fill: retrieve the fields and `grib_compare -r` against the
source files in `archive_src/`; rerun `find_gaps.py`.

## Known issues

- **147, 201807 monthly:** archive has 2 fewer non-missing points than our
  result; cause unknown, values agree to rounding.
- **Cost precheck unreliable when data is partly on disk**; trust retrieve logs.
- **MARS/ECFS outages** stall stages; check https://status.ecmwf.int/ first.
- **MARS rejects a date range for `moda`**; use the first of the month.
- **Template bug:** `mars_request_sfc_levels_fc_sums_moda` lacked a comma after
  `param=`. Completeness numbers for monthly FC sums from the old checker may be
  affected. `find_gaps.py` parses the template either way.
- **Completeness templates and archive differ by era:** e.g. 260650 and the
  min/max are in the 1995 monthly archive but not 2018's. Per decision, the
  templates define complete, so these are filled.
