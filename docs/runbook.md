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

## 8. Production: many months, all products

`bin/run_months.sh` fills whole months in one pass: it fetches and computes
what the month lacks, then writes an archive script for nhx. What a month lacks
comes from its census report (`--census DIR`, default `$FILLROOT/census`;
keep a copy off scratch, e.g. `$PERM/CARRA1/census_202611`, since scratch is
purged after 30 days without access):

| Month lacks | Fetched | Inputs |
|---|---|---|
| FC products only (most of 1995–2018) | surface FC inputs | ~15 GB |
| + surface AN | surface group | ~35 GB |
| + upper-air AN (about 20 months) | + that level type's group | up to ~750 GB |
| nothing we produce | skipped | – |

An AN level type with any gap is fetched for the whole month (monthly means
need every day). `--full` fetches every group as before; a month without a
census report is fetched in full. `$W/needs.txt` records the choice. Measured on
199501, full month: fetch 3 h, means 23 min (surface) to several hours
(model levels).

```
lane 0:  fetch m1 ─ verify ─┬─ means sfc,sol,pl,hl,ml + fc ─ finish m1
                            └─ fetch m3 ─ verify ─┬─ compute ─ finish m3
lane 1:  fetch m2 ─ ...                           └─ fetch m5 (waits for finish m1)
```

- **Lanes** (`--lanes`, default 2) bound the load on MARS: within a lane, a
  month's fetch starts when the previous fetch is verified.
- **Compute runs outside the lanes**, one job per level type plus one for FC,
  so the next fetch does not wait for it.
- **Disk:** a fetch also waits until the month `--ahead`+1 places back in its
  lane has finished (default `--ahead 1`: at most 2 months of inputs per lane).
  Check a month's size with `du -sh $W` and the scratch quota before raising it.
- The three groups of a month are fetched in parallel; `--serial-groups` runs
  them one after another if the MARS team prefers.

```bash
# 1. work list from the census: months that lack anything we produce
python3 bin/worklist.py $PERM/CARRA1/census_202611 --out $FILLROOT/worklist.txt   # --interleave: both origins month by month

# 2. submit a batch
C=$PERM/CARRA1/census_202611
bin/run_months.sh $FILLROOT/worklist.txt --census $C --lanes 2 --limit 10 --dry-run   # shows what each month fetches
bin/run_months.sh $FILLROOT/worklist.txt --census $C --lanes 2 --limit 10
#    run again for the next batch: submitted months are skipped and new jobs
#    queue behind the running lanes ($FILLROOT/runner.lanes)

# 3. watch
bin/runner_status.sh
```

States (`$FILLROOT/<origin>/<period>/month.status`):

| State | Meaning |
|-------|---------|
| `submitted` | jobs queued or running (shows which); "no job in queue" means a job died: read the logs in that folder |
| `fetched ... short=N` | retrieves done; N files have fewer fields than expected (source data missing in MARS) |
| `ready_for_nhx requests=R fields=F` | archive script written, inputs deleted |
| `... short_input` | some input was missing; products follow the 8-analyses and 27-day rules |
| `... compute_failed=an_ml inputs_kept` | a compute job failed; the rest is ready, inputs kept for a rerun |
| `nothing_to_archive` | the gaps were filled meanwhile |
| `failed ...` | see the reason; resubmit with `--retry-failed` |
| `verified` | MARS has everything we computed for the month |

```bash
# 4. nhx: submit every ready archive script not submitted before; at most
#    --parallel (default 3) run at once, the rest wait in SLURM
bin/nhx_submit_ready.sh /ec/res4/scratch/dnk8688/mars-pull/carra1 --dry-run
bin/nhx_submit_ready.sh /ec/res4/scratch/dnk8688/mars-pull/carra1 --parallel 3

# 5. after nhx's jobs: confirm against MARS, then free the space
bin/runner_status.sh --verify            # ready_for_nhx -> verified when nothing of ours is left
bin/runner_status.sh --verify --cleanup  # deletes archive sources, daily files and inputs of verified months
```

Archive requests: days with the same block of missing fields (params ×
levels) go into one request, `DATE = d1/TO/dN`, split only above 3,000 fields
(`gen_archive.py --max-fields`). A month of FC daily sums is one request instead
of 31; this follows the MARS team's advice (archive and list slots are scarce).

A month whose compute failed can be rerun without fetching again, as long as
its inputs are kept: `cd $W && sbatch $R/bin/means_calc.sbatch $P $O <levtype>`,
then `sbatch $R/bin/month_finish.sbatch $P $O`.

### Bookkeeping: how far are we?

```bash
python3 bin/progress.py --years        # writes $FILLROOT/progress.csv
```

Joins the census (what MARS lacked when it ran: the baseline) with each
month's state (`month.status`, else `ledger.csv`). Prints months and fields per
state (complete, not_started, running, failed, ready, archived), the share of
producible fields filled, and with `--years` a table per year and origin.
`progress.csv` has one row per month for sharing or plotting.

`ledger.csv` is now written by both drivers: `run_months.sh` marks a month
`running`, the finish job `done` or `failed`, `runner_status.sh --verify`
`verified`. `fill_period.sh` refuses a month someone else has running, and
`run_months.sh` skips a month that `fill_period.sh` is running.

The census is a snapshot. Rerun `bin/census.sbatch` (MARS `list` only, no tape)
after every few production batches, then `progress.py` again: that measures
progress against MARS itself, not only against our own state files.

### Several fillers: the shared ledger

When more than one person runs batches, the team keeps one ledger, on a folder
everyone can write (group or ACL), and every filler points `LEDGER` at it:

```bash
# once, by whoever sets it up (here dnk8688)
S=/perm/dnk8688/CARRA1/shared; mkdir -p $S && chmod 2770 $S
mv $SCRATCH/mars-pull/carra1/ledger.csv $S/ledger.csv            # keep the history so far
ln -s $S/ledger.csv $SCRATCH/mars-pull/carra1/ledger.csv         # jobs already queued still find it
# team members in another unix group: setfacl -m u:<user>:rwX $S $S/ledger.csv

# every filler, every session (e.g. in ~/.bashrc)
export LEDGER=/perm/dnk8688/CARRA1/shared/ledger.csv
```

Then plan by claiming, run what you claimed:

```bash
python3 bin/worklist.py $C --origin no-ar-cw --out $FILLROOT/worklist.txt
bin/claim_months.sh $FILLROOT/worklist.txt --limit 100      # writes $FILLROOT/claimed.txt
bin/claim_months.sh no-ar-ce 199602 199605-199612            # or name the months yourself
bin/run_months.sh $FILLROOT/claimed.txt --census $C --lanes 1 --limit 100
python3 bin/progress.py --census $C                          # whole team, per person
```

`claimed.txt` always lists every month you hold as `planned`, so claiming
more adds to it; submitted months become `running` and drop out of it.
A claimed month is `planned` under your name; the runner skips any month another
person holds (unless they marked it `failed`), so two fillers never run the same
month. `fill_period.sh` reads the same `LEDGER`.

### Long batches: topping up

SLURM allows 100 queued jobs per user (association MaxSubmit; check with
`sacctmgr show assoc user=$USER format=account,maxsubmit,maxjobs`). A month is
5-9 jobs, so one submit holds about 15 months. Rerun the same command to top up
as months finish; months already submitted are skipped:

```bash
bin/run_months.sh $FILLROOT/claimed.txt --census $C --lanes 2 --limit 1000 --max-jobs 90
```

`--max-jobs 90` stops before your queue would pass 90 jobs, leaving room under
the limit. Without it the runner stops at the first refused submit (exit 3).
New months go into the lane with the fewest months queued. Planned for January:
ecFlow (with the merge of Åsmund's suite), which feeds months as they finish.
