# Runbook — filling CARRA means for one period

How to fill the daily/monthly means for one period, end to end. Work is done
**by period** (all parameters together, because retrieval is tape-bound). Do one
period at a time, top of the period-priority list first.

> **Scope today:** this runs the **AN (analysis) monthly means** end to end. The
> FC / accumulated products (precip, fluxes, radiation, min/max) are a separate
> stage not yet built — see `docs/an_pipeline_status.md`.

> **Accounts.** Fetch and compute as your **own** user. Archiving to `marser` is
> done as **nhx** (only nhx has write rights). The archive stage GENERATES an
> nhx-runnable script; nhx submits it.

> **Wind direction is excluded** (`260260` sfc, `3031` hl) — stripped from the
> fill and guarded. Do not re-enable until the circular-mean fix lands.

---

## Quick path — `fill_period.sh` (one command)

```bash
./bin/fill_period.sh PERIOD ORIGIN            # e.g. ./bin/fill_period.sh 199501 no-ar-cw
```

Runs: **gen → guard → cost → fetch → means → archive**. Each stage fails loudly
and records progress to a shared ledger (`$FILLROOT/ledger.csv`), so work is
**resumable** and safe for several people (the driver refuses a period another
person has `running`). Useful flags:

```bash
./bin/fill_period.sh 199501 no-ar-cw --from means    # re-run from a given stage
./bin/fill_period.sh 199501 no-ar-cw --to fetch      # stop after a given stage
LEVTYPES=sfc ./bin/fill_period.sh 199501 no-ar-cw    # restrict level types (default: all 5)
```

Check backlog state:

```bash
column -t -s, $FILLROOT/ledger.csv    # period,origin,status,stage,owner,workdir,updated
```

The sections below document each stage so you can run one by hand or debug a
failure.

---

## 0. Prerequisites (once)

```bash
module load ecmwf-toolbox          # mars + grib_set/grib_get/grib_count/grib_copy
module load python3                # the generator, means and stamp are python3
python3 -c "import yaml" || pip install --user pyyaml
( cd src && ./compile_aa.sh )      # build src/grib_mean.x
export FILLROOT=$SCRATCH/mars-pull/carra1    # per-period work dirs live here
```

---

## 1. Choose a period

```bash
export PERIOD=199501                 # YYYYMM
export ORIGIN=no-ar-cw               # no-ar-cw (West) | no-ar-ce (East)
export WORK=$FILLROOT/$ORIGIN/$PERIOD
```

---

## 2. gen — generate the fetch (with drift guard)

```bash
python3 mars_scr/gen_mars_fetch.py \
    --period $PERIOD --origin $ORIGIN \
    --config mars_scr/arxiv_fields.yml \
    --products config/moda_products_carra1.tsv \
    --outdir $WORK --cost
```

`--products` runs the **drift guard**: it asserts the fetch's AN param lists
match the archive's product set, failing loudly on divergence. Produces
`stage{1,2,3}.sh`, `retrieve{1,2,3}.sh`, `cost{1,2,3}.sh`, `expect_manifest.yml`.
Tape groups: **1** = HL/PL/ML, **2** = SFC, **3** = SOL (each AN+FC).

---

## 3. guard + cost (cheap — no tape, no data)

```bash
bash tools/assert_no_winddir.sh $WORK/retrieve1.sh $WORK/retrieve2.sh $WORK/retrieve3.sh
bash $WORK/cost1.sh      # (cost2.sh = SFC, cost3.sh = SOL)
```

Read per block: `number_of_tapes` should be small (1 confirms the merge is
tape-optimal); `number_of_fields` vs the manifest tells you completeness (fewer =
genuine gaps, which is what you are filling).

---

## 4. fetch — stage then retrieve, paired

```bash
cd $WORK
for g in 1 2 3; do
  jid=$(sbatch --parsable stage${g}.sh)
  sbatch --dependency=afterok:$jid retrieve${g}.sh
done
```

Retrieve immediately after its own stage. Verify (fast — reads MARS's own count,
not grib_count over hundreds of GB):

```bash
grep number_of_fields $WORK/mars_ret_*.out
```

Sum and compare to `total_expect` in `expect_manifest.yml`. The driver's `fetch`
stage does this automatically.

---

## 5. means — compute AN monthly means + stamp (runs as a SLURM job)

The means stage runs on a **compute node**, not the login node (the upper-air
levels read hundreds of GB), and survives logout. The driver submits
`means_calc.sbatch` and waits. To run it by hand:

```bash
sbatch bin/means_calc.sbatch $PERIOD $ORIGIN sfc,sol,pl,ml,hl
```

`means_calc.sbatch` does two steps:

1. **compute** — `calc_means_clean.py` produces AN monthly means for exactly the
   product-matrix params present in the fetch (`-k time,step` daily, then
   `-k date -n <ndays>` monthly). AN-only; fc products are skipped (accum stage).
2. **stamp** — `stamp_monthly_mean_an.py` sets the monthly-mean product
   definition (template 8, `typeOfStatisticalProcessing=0`, `lengthOfTimeRange =
   NDAYS*24-3`). The stamp is **idempotent** (already-stamped files count as
   done) and `--products`-filtered (stale non-product files are skipped), so
   re-running a period is safe.

Output: `$WORK/means/mon_mean.an.<param>.<lev>.<period>.grib2`, stamped and
group-readable.

> **Warnings are informative, not fatal.** `calc_means_clean.py` warns when a
> matrix product is absent from the fetch (a gap to fill) or when the fetch holds
> a param not in the matrix (an over-fetched static — skipped). A period fetched
> with an older config may show these; a clean re-fetch will not.

---

## 6. archive — generate the nhx script (driver does NOT archive)

```bash
./bin/fill_period.sh $PERIOD $ORIGIN --from archive --to archive
```

This writes `$WORK/archive_<period>_<origin>_as_nhx.sh`: one `mars archive` per
stamped AN monthly mean, **`expect=1`** each, with a wind-dir refusal guard and a
**product-matrix filter** (statics / non-products are not archived). Then hand it
to nhx:

```bash
# as nhx:
sbatch $WORK/archive_<period>_<origin>_as_nhx.sh
```

Confirm no "permission denied" (nhx must read the source files — they are
group-readable) and that every `EXPECT` was met.

---

## 7. verify + record

- Re-run the completeness check for the period; confirm the filled gaps now show
  present.
- Note the period done in the tracking list.

---

## Validation (proving the means, not just the plumbing)

To confirm the arithmetic against ground truth, pick a **present** month (its
official means already archived) and compare:

```bash
# official moda an means already exist for a present month, e.g. 201807
bash bin/retrieve_moda_compare.sh 201807 no-ar-cw an $WORK/official $WORK/means 134 151 167 235
# -> VALUES MATCH per param (grib_compare -c values silent)

# full header+values match after stamping:
for P in 134 151 167 235; do
  grib_compare -P $WORK/means/mon_mean.an.$P.sfc.201807.grib2 \
                  $WORK/official/official.an.$P.sfc.201807.grib
done
# -> silent = complete match (template 8, stat-process keys, values)
```

201807 no-ar-cw was validated this way: values identical to 1e-6, and after the
template-8 stamp the full `grib_compare` is silent — the computed monthly means
are byte-faithful monthly-mean products.

---

## Troubleshooting

- **means job FAILED but the log shows means computed** — likely a re-run over
  already-stamped or stale non-product files. The current stamp is idempotent and
  `--products`-filtered, so update to the latest `stamp_monthly_mean_an.py` and
  `means_calc.sbatch`; optionally `rm` stale `mon_mean.an.{172,173,228002}.*`.
- **`SBATCH_EXPORT=NONE` / vars not reaching the job** — ECMWF's jobfilter does
  not propagate your login environment. `means_calc.sbatch` auto-derives `REPO`
  from its own path; the driver passes `FILLROOT`/`PRODUCTS` via `--export`.
- **gen fails with "an lists have drifted from the product matrix"** — the fetch
  config and `moda_products_carra1.tsv` disagree. Fix `arxiv_fields.yml` (or
  update the matrix + NOTES if the archive set really changed).
- **A retrieve returns fewer fields than expected** — expected for a fill (holes
  are what you are repairing). Check against `expect_manifest.yml`.
- **Permission denied on archive** — source GRIBs not readable by nhx; the driver
  makes `$WORK` group-readable, but confirm with `ls -l`.