# CARRA means backfill (means-backfill branch)

Scripts to fill gaps in the CARRA1 daily and monthly means, hardened against
silent failures and made runnable by colleagues other than the original author.

**Branched from `nhx-repair`** of `dmidk/carra_means`. See the plan doc for the
full background, priorities and design decisions.

## Status at a glance

| Path | State |
|------|-------|
| **AN monthly means** (analysis products) | **Done & validated** — values + GRIB headers byte-identical to the archive. Runs end-to-end via `fill_period.sh`. |
| **FC / accumulated means** (precip, fluxes, radiation, min/max) | **Not built yet** — needs step-differencing + T+3 construction. Separate stage. |
| Wind direction (`260260` sfc, `3031` hl) | **Excluded** (naive linear mean is wrong at the 0/360 wrap). |
| Renamed-from-source (`235244`, `263006`) | **Deferred** — archived under a paramId differing from source (173, 260649). See `config/moda_products_carra1.NOTES.md`. |

## What this is for

The means are filled **by period, not by parameter** — all parameters for a
period come off the same tapes together, so the unit of work is one period at a
time. Prioritisation is about **which periods** to fill first (most-missing
first), not which parameters.

## The AN pipeline (what works today)

One command drives a period through the whole chain:

```bash
./bin/fill_period.sh PERIOD ORIGIN        # e.g. ./bin/fill_period.sh 199501 no-ar-cw
```

Stages: **gen → guard → cost → fetch → means → archive** (see `docs/runbook.md`).
Progress is recorded to a shared ledger (`$FILLROOT/ledger.csv`), so work is
resumable and safe for several people at once. Fetch output lives in the owner's
`$SCRATCH` but is group-readable, so nhx (archiving) and other group members
(resume) read it directly — no copy needed.

The `means` stage is **AN-only** today: it computes the analysis monthly means
and stamps them with the correct monthly-mean product definition (template 8).
The `archive` stage **generates** an nhx-run script; it does not archive (nhx has
the only marser write rights — privilege separation).

## The authoritative product set

`config/moda_products_carra1.tsv` is the list of archived `stream=moda` products
(levtype, type, param), pulled from the live archive. It is the single source of
truth for *what the pipeline should produce*. Regenerate it with
`list_moda_products.sh` if the archive's product set ever changes.

The AN/FC split (CARRA1):

| levtype | an products | fc products |
|---------|-------------|-------------|
| sfc     | 28          | 27 (all accumulated) |
| sol     | 2           | — |
| pl      | 14          | — |
| ml      | 11          | — |
| hl      | 7           | — |

Only sfc has fc products, and **every** fc product is accumulated (step-diff
stage). So the AN means stage is AN-only at every level type.

## Two config sources — kept in sync by a guard

There are two parameter sources that historically drifted apart:

- `mars_scr/arxiv_fields.yml` — what is **fetched** (the fill/fetch path).
- `config/moda_products_carra1.tsv` — what is **archived** (the product set).

`gen_mars_fetch.py --products` now asserts the fetch's AN lists match the product
matrix (accounting for source-only statics, wind direction, and the deferred
renamed products). A divergence fails loudly at generation time. Always pass
`--products`; `fill_period.sh` does so automatically.

## Layout

```
bin/                 fill_period.sh (driver), means_calc.sbatch (compute+stamp job)
mars_scr/            gen_mars_fetch.py + arxiv_fields.yml (fetch config)
means_scr/           calc_means_clean.py (AN means), stamp_monthly_mean_an.py (template-8)
src/                 grib_mean.f90 / grib_mean.x (the averaging binary)
config/              moda_products_carra1.tsv (product matrix) + .NOTES.md, fill.conf
tools/               assert_no_winddir.sh, exclude_winddir.py, list_moda_products.sh
docs/                runbook.md, an_pipeline_status.md
```

## Prerequisites

- MARS and eccodes CLI: `module load ecmwf-toolbox` (`mars`, `grib_set`,
  `grib_get`, `grib_count`, `grib_copy`).
- Python 3 with `pyyaml`: `module load python3`.
- `grib_mean.x` — build once: `( cd src && ./compile_aa.sh )`. Build your own
  rather than relying on another user's copy (and because the wind-direction
  circular-mean fix will eventually live in `src/grib_mean.f90`).
- Archiving runs as **nhx** (only account with marser write rights). Develop and
  run gen..means as your own user; the archive step is a separate nhx-run script.

## Validation (how we know the AN means are right)

For a present month (201807 no-ar-cw), the computed AN monthly means were
compared field-by-field against the official archived `moda` means:

- **values**: `grib_compare -c values` silent (identical to 1e-6) for all tested
  params (134 sp, 151 msl, 167 2t, 235 skt).
- **headers**: after the template-8 stamp, full `grib_compare` is silent too —
  our monthly means are byte-faithful monthly-mean products.

See `docs/runbook.md` §Validation to reproduce.