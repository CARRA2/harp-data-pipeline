# Runbook: filling CARRA1 means for one month

The unit of work is **one month, all missing products**. Start by asking what
is missing; the answer decides which procedure to use.

> **Accounts.** Fetch and compute as your own user. Archiving to `marser` is
> done by **nhx**, who submits the script the pipeline generates.
>
> **Before submitting anything**, check https://status.ecmwf.int/. During MARS
> or ECFS problems, stages wait in the server queue for hours.

---

## 0. Setup (every session)

```bash
module load ecmwf-toolbox python3
export FILLROOT=$SCRATCH/mars-pull/carra1
export REPO=/path/to/carra_means
cd $REPO
P=199501; O=no-ar-cw; W=$FILLROOT/$O/$P
```

Once per checkout: `( cd src && ./compile_aa.sh )` builds `grib_mean.x`.

Long jobs: run in **tmux** so a logout doesn't stop them.

```bash
tmux new -s fill            # re-run the setup block inside
# detach: Ctrl-b, release, then d
tmux ls ; tmux attach -t fill            # on the same login node
# scroll: Ctrl-b then [ ; arrows / PgUp ; q to leave
```

---

## 1. What is missing?

```bash
mkdir -p $W
python3 mars_scr/find_gaps.py --period $P --origin $O \
    --templates missing_data/mars_templates_carra1 --out $W/gaps.yml
```

About a minute, no tape. One line per completeness template with
`present / expected`, then `to fill: N groups, M fields`. Parameters that are
never filled (wind direction, deferred, monthly precipitation type) are listed
separately. Details per parameter and day:

```bash
python3 - $W/gaps.yml <<'EOF'
import sys, yaml
for i in yaml.safe_load(open(sys.argv[1]))["missing"]:
    n = len(i["dates"]) * len(i["levels"] or [None])
    print(f'{i["stream"]} {i["type"]} {i["levtype"]:3} {i["param"]:>7} {n:5} fields '
          f'{i["dates"][0]}..{i["dates"][-1]}  {i["status"]}')
EOF
```

Then pick the procedure:

- **Only daily FC sums missing** (`mars_request_sfc_levels_fc_sums_dame`; most
  of the record from 1995): section 2.
- **Anything else we can produce** (monthly AN or FC means): section 3.
- **Products not built yet** (daily AN means, daily FC instantaneous, min/max):
  `gen_archive.py` reports them as "not scheduled"; nothing to do yet.

---

## 2. Daily FC sums only (surface group, about an hour)

```bash
./bin/fill_period.sh $P $O --to gen                # scripts only, no tape
cd $W
jid=$(sbatch --parsable stage2.sh)                 # surface, broad stage
sbatch --dependency=afterok:$jid retrieve2.sh      # right after it
```

When `squeue -u $USER` is empty, check the retrieve (31-day month shown):

```bash
grep -hE "fields retrieved|ERROR" $(ls -t $W/mars_ret_2.*.out | head -1)
#   6944 (AN sfc), 4416 (FC accumulated inputs), 1024 (FC instantaneous inputs)
```

Compute the daily sums (minutes):

```bash
cd $REPO
python3 -u means_scr/calc_fc_means.py --period $P --workdir $W --daily --no-monthly
ls $W/means/day_sum.fc.*.sfc.$P.grib2 | wc -l     # 23
```

Then section 4.

---

## 3. Full month (all groups)

```bash
./bin/fill_period.sh $P $O        # gen → guard → cost → fetch → means → fcmeans → archive
```

Progress in `$W/fill.log`. Useful flags: `--from STAGE`, `--to STAGE`,
`LEVTYPES=sfc` to restrict the AN level types. The driver refuses a month
another user has `running` in `$FILLROOT/ledger.csv`.

Checks per stage:

- **cost:** `grep -E "^===== |number_of_fields|number_of_tapes" $W/fill.log | tail -30`.
  Counts can be far too low if data is partly on disk; trust the retrieve log.
- **fetch:** `grep -hE "fields retrieved|ERROR" $W/mars_ret_*.out`
- **means / fcmeans:** batch logs `means_calc.<id>.out` / `fc_means.<id>.out`
  in `$W`. fcmeans ends with `27/27 FC monthly means, 23/23 daily-sum files`.

The `archive` stage is section 4.

---

## 4. Archive (generate as you, submit as nhx)

```bash
./bin/fill_period.sh $P $O --from archive          # runs gen_archive.py
grep -E "archive requests|not scheduled" $W/fill.log | tail -5
```

This asks MARS what is missing *now*, writes source files with exactly those
fields to `$W/archive_src/`, and writes `$W/archive_${P}_${O}_as_nhx.sh`. For
each request the script lists MARS first and skips it if any field exists,
archives with production's keys and `EXPECT`, then lists again.

Review one request before handing it over:

```bash
sed -n '/--- 1\//,/^fi$/p' $W/archive_${P}_${O}_as_nhx.sh
```

nhx submits it:

```bash
sbatch $W/archive_${P}_${O}_as_nhx.sh
```

Its log ends with `done=N skipped=S failed=F`. The job exits non-zero if
anything was skipped or failed; `SKIP` means the fields already existed,
`FAIL` means MARS lists a different count after archiving.

**First time on a new product type:** test one request first:

```bash
S=$W/archive_${P}_${O}_as_nhx.sh; T=$W/archive_${P}_day1_as_nhx.sh
awk '/^# --- 2\//{skip=1} /^echo "archive /{skip=0} !skip' $S > $T; chmod g+rx $T
```

nhx submits `$T`; then the full script, which skips the request already done.

---

## 5. Verify

```bash
python3 mars_scr/find_gaps.py --period $P --origin $O \
    --templates missing_data/mars_templates_carra1 --out /tmp/gaps_after.yml \
    | grep -E "missing|to fill"
```

`to fill: 0` means the month is complete for everything we produce. Spot-check
that MARS stored what was sent (one day shown):

```bash
mars <<EOF >/dev/null 2>&1
retrieve, class=rr, database=marser, date=${P}01, expver=prod, levtype=sfc,
    origin=$O, stream=dame, type=fc,
    param=47/146/147/169/175/176/177/178/179/210/211/174008/228228/235015/235017/235018/235019/235071/235072/260259/260264/260430/260645,
    target="/tmp/archived_check.grib"
EOF
grib_compare -r /tmp/archived_check.grib $W/archive_src/dame_fc_sfc_${P}01_1200.grib2 && echo IDENTICAL
```

Afterwards the large inputs in `$W` (`*.grb`) can be deleted; keep
`archive_src/`, `means/` and the logs until the month is confirmed.

---

## 6. Validating a product type against the archive

Use a month where those products are archived. Don't submit archive scripts for
validation months.

```bash
bash bin/validate_fc.sh 201807 no-ar-cw                 # FC monthly
python3 bin/validate_fc_daily.py 202307 no-ar-cw        # FC daily sums (needs its surface fetch)
bash bin/retrieve_moda_compare.sh 201807 no-ar-cw an $W/official $W/means 134 151 167 235   # AN monthly
```

Verdicts: `MATCH` identical, `ROUNDING` ≤ 3 packing steps, `HEADER` a key
differs (named), `DIFF` a real difference. Known: 147 monthly for 201807 shows
`HEADER numberOfValues` (2 grid points).

---

## 7. Troubleshooting

- **Stage log ends at `Callback at address ...` without `Server task`.** Waiting
  in the MARS server queue; check the status page, cancel and resubmit later.
- **`CANCELLED+` / `cancelled_by_root_TIME_LIMIT`.** Hit its time limit.
  Generated scripts set 12 h (stage) and 8 h (retrieve); otherwise resubmit with
  `--time=`. A retrieve waiting on a cancelled stage stays
  `PENDING (Dependency)` forever: `scancel` it.
- **`sacct` doesn't show a job.** It cuts names to 10 characters
  (`mars_stag+`); grep for less.
- **Can't find a job log.** SLURM writes it where you submitted from.
- **Empty log while Python runs.** Use `python3 -u` when redirecting to a file.
- **`SBATCH_EXPORT=NONE`.** Login environment doesn't reach jobs; batch scripts
  find the repo themselves.
- **MARS `moda` list with a date range errors.** Use the first of the month.
- **`find_gaps.py` stops with "MARS list failed".** It never treats an error as
  "nothing archived"; the message shows the MARS error.
- **gen fails with "lists have drifted from the product matrix".** Fix
  `mars_scr/arxiv_fields.yml`, or update the matrix if the archive changed.

---

## 8. Many months: the surface-FC run

Fills, for every month in the census, the gaps one surface fetch can cover:
daily FC sums (23), monthly FC sums (23) and monthly FC instantaneous means (4).
Per month: one broad SFC stage, a narrow retrieve of the FC inputs only (5440
fields, about 16 GB for a 31-day month), local compute, nhx archive script,
inputs deleted.

**Before the first batch, once:** check that this eccodes reads the monthly
instantaneous means under the archived paramId (newer eccodes versions may
read a time mean of 78 as 235087):

```bash
grib_ls -p paramId,shortName $WORK/means/mon_mean.fc.78.sfc.$PERIOD.grib2   # from a validated month
```

Must print 78. If not, `gen_archive.py` refuses those fields
("encodes paramId ..., NOT archived") and the month's status says
`paramId_mismatch=N`; ask the MARS team before going on.

```bash
# 1. work list from the census (one line per month: origin period fields)
python3 bin/worklist.py $FILLROOT/census --out $FILLROOT/worklist.txt

# 2. submit a batch: N lanes in parallel, each month waits for the previous one in its lane
bin/run_surface_fc.sh $FILLROOT/worklist.txt --lanes 2 --limit 20 --dry-run
bin/run_surface_fc.sh $FILLROOT/worklist.txt --lanes 2 --limit 20
#    run again later for the next batch: done months are skipped, new jobs
#    queue behind the running lanes ($FILLROOT/runner.lanes)

# 3. watch
bin/runner_status.sh
```

States (`$FILLROOT/<origin>/<period>/fc_month.status`):

| State | Meaning |
|-------|---------|
| `submitted` | jobs queued or running (shows which); "no job in queue" means a job died: read the logs in that folder |
| `ready_for_nhx requests=R fields=F` | archive script written, inputs deleted |
| `ready_for_nhx ... partial(...)` | some products could not be computed (missing input days); the rest is ready. Inputs kept |
| `nothing_to_archive` | the gaps were filled meanwhile |
| `failed ...` | see the reason; resubmit with `--retry-failed` |
| `verified` | MARS has no surface-FC gaps left for the month |

```bash
# 4. nhx: submit every ready archive script not submitted before
#    (records in ~nhx/carra_archive_submitted.txt, logs in ~nhx/carra_archive_logs/)
bin/nhx_submit_ready.sh /ec/res4/scratch/dnk8688/mars-pull/carra1 --dry-run
bin/nhx_submit_ready.sh /ec/res4/scratch/dnk8688/mars-pull/carra1 --limit 20

# 5. after nhx's jobs: confirm against MARS, then free the space
bin/runner_status.sh --verify            # ready_for_nhx -> verified when nothing is left
bin/runner_status.sh --verify --cleanup  # deletes archive sources and daily-sum files of verified months
```

Failures stay visible: a failed stage cancels the month's retrieve and compute
(`--kill-on-invalid-dep`) without stopping the lane, and any month whose jobs
vanished shows "no job in queue".
