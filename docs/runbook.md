# Runbook: filling CARRA1 means for one period

Work is done **one month at a time, all parameters together**. Pick the next
period from the priority list (most missing first).

> **Accounts.** Fetch and compute as your own user. Archiving to `marser` is
> done by **nhx**: the driver generates the archive script, nhx submits it.
>
> **Wind direction is excluded** (`260260` sfc, `3031` hl) and guarded.
>
> **Before submitting anything**, check https://status.ecmwf.int/. During MARS
> or ECFS problems, stages sit in the server queue for hours.

---

## 0. Setup (every session)

```bash
module load ecmwf-toolbox python3
export FILLROOT=$SCRATCH/mars-pull/carra1
export REPO=/path/to/carra_means          # your checkout
cd $REPO
```

Once per checkout: build `grib_mean.x` with `( cd src && ./compile_aa.sh )`.

The fetch and means stages wait on SLURM jobs for an hour or more. Run the
driver inside **tmux** so a logout doesn't stop it:

```bash
tmux new -s fill            # start; re-run the setup block inside it
# detach: Ctrl-b, release, then d
tmux ls                     # list sessions (on the same login node)
tmux attach -t fill         # re-attach (ssh to the same node first)
# scroll inside tmux: Ctrl-b then [ ; arrows / PgUp ; q to leave
```

---

## 1. Run a period

```bash
./bin/fill_period.sh 199501 no-ar-cw
```

Stages: **gen → guard → cost → fetch → means → fcmeans → archive**. Progress is
logged to `$FILLROOT/<origin>/<period>/fill.log`. Useful flags:

```bash
./bin/fill_period.sh 199501 no-ar-cw --from means     # resume from a stage
./bin/fill_period.sh 199501 no-ar-cw --to cost        # stop after a stage
LEVTYPES=sfc ./bin/fill_period.sh 199501 no-ar-cw     # restrict AN level types
column -t -s, $FILLROOT/ledger.csv                    # who is doing what
```

The driver refuses a period another user has `running` in the ledger.

---

## 2. What each stage does and how to check it

All paths below are in the period directory, `W=$FILLROOT/<origin>/<period>`.

### gen, guard, cost (minutes, no tape)

`gen` writes `stage{1,2,3}.sh`, `retrieve{1,2,3}.sh`, `cost{1,2,3}.sh` and
`expect_manifest.yml`, and fails if the fetch config has drifted from
`config/moda_products_carra1.tsv`. `guard` aborts on wind direction. `cost`
reports field and tape counts per block:

```bash
grep -E "^===== |number_of_fields|number_of_tapes" $W/fill.log | tail -30
```

For a month nobody has fetched recently the counts should equal the manifest.
**If part of the data is already on disk, the counts can be far too low**: the
listing seems to report only the cached part. Trust the retrieve log instead.

### fetch (one tape pass per group, typically an hour or more)

Three stage → retrieve pairs. Group 2 (surface) also stages the day before the
month and retrieves the two FC input files:

| File | Expected fields (31-day month) |
|------|------------------|
| `AN_SFC_<period>.grb` | 28 params × 8 times × 31 days = 6944 |
| `FC_ACC_SFC_<period>.grb` | 23 × 2 runs × 3 steps × 32 days = 4416 |
| `FC_INSTA_SFC_<period>.grb` | 4 × 8 runs × 32 days = 1024 |

The driver sums the counts in `mars_ret_*.out` and compares them with the
manifest. To check by hand:

```bash
grep -hE "fields retrieved|ERROR" $W/mars_ret_*.out
```

Don't `grib_count` the big files; it takes many minutes.

### means (SLURM job, ~20 min for sfc, longer for all levels)

`bin/means_calc.sbatch`: AN daily and monthly means, then the template-8 stamp.
Re-running is safe: already-stamped files are skipped. Output:
`$W/means/mon_mean.an.<param>.<lev>.<period>.grib2`.

Warnings in the log list matrix products missing from the fetch (real gaps) and
fetched parameters that aren't products (skipped).

### fcmeans (SLURM job, minutes)

`bin/fc_means.sbatch`: the 27 FC monthly means from `FC_ACC_SFC_` and
`FC_INSTA_SFC_`, no MARS requests. A parameter missing any input for any day
gets no monthly mean, and the job fails listing it. Output:
`$W/means/mon_mean.fc.<param>.sfc.<period>.grib2`.

### archive (instant)

Writes `$W/archive_<period>_<origin>_as_nhx.sh`: one `mars archive` per monthly
mean in the product matrix, `expect=1` each, with a wind-direction refusal.

```bash
grep -c '^archive,' $W/archive_*_as_nhx.sh     # AN + FC products produced
```

Hand the script to nhx, who submits it:

```bash
sbatch $W/archive_<period>_<origin>_as_nhx.sh   # as nhx
```

Check its log for `EXPECT` failures and "permission denied".

---

## 3. Validating against the archive

Use a month whose official means are already archived (e.g. 201807).

```bash
# FC: one MARS request for the 27 official fields, then local compares
bash bin/validate_fc.sh 201807 no-ar-cw
# expect MATCH or ROUNDING; 147 shows HEADER (numberOfValues, 2 points): known

# AN: per parameter
bash bin/retrieve_moda_compare.sh 201807 no-ar-cw an $W/official $W/means 134 151 167 235
for P in 134 151 167 235; do
  grib_compare -P $W/means/mon_mean.an.$P.sfc.201807.grib2 \
                  $W/official/official.an.$P.sfc.201807.grib
done                    # silent = identical
```

Do **not** submit the archive script for a validation month: its means are
already archived.

---

## 4. Troubleshooting

- **Stage log ends at `Callback at address ...` with no `Server task` line.**
  The request is waiting in the MARS server queue, not on tape. Check
  https://status.ecmwf.int/; cancel and resubmit when it is green.
- **Job `CANCELLED+` / `cancelled_by_root_TIME_LIMIT`.** It hit its SLURM time
  limit. Generated scripts set their own (stage 12 h, retrieve 8 h); resubmit
  by hand with `--time=` if needed. A retrieve waiting on a cancelled stage
  stays `PENDING (Dependency)` forever: `scancel` it.
- **Can't find a job log.** SLURM writes `<job>.<id>.out` in the directory you
  submitted from.
- **Log stays empty while a Python job runs.** Fixed with `python3 -u` in the
  batch scripts; if you run a script by hand into a file, add `-u`.
- **`ECMWF jobfilter` sets `SBATCH_EXPORT=NONE`.** Your login environment does
  not reach jobs; the batch scripts find the repo from their own location.
- **means job FAILED after computing.** Usually stale files in `$W/means` from an
  older run; current scripts skip non-products and already-stamped files.
- **gen fails with "lists have drifted from the product matrix".** Fix
  `mars_scr/arxiv_fields.yml`, or update the matrix if the archive changed.
- **A retrieve returns fewer fields than expected.** Possible for a gap month;
  compare with `expect_manifest.yml` to see which blocks are short.