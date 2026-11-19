#!/usr/bin/env bash
# fill_period.sh - fill the CARRA1 means for ONE period, end to end.
#
#   fill_period.sh PERIOD ORIGIN [--from STAGE] [--to STAGE]
#
#   PERIOD   YYYYMM  (e.g. 199501)
#   ORIGIN   no-ar-cw | no-ar-ce
#   --from   start at this stage (default: the period's recorded stage, or 'gen')
#   --to     stop after this stage (default: 'archive')
#
# Stages (in order):
#   gen       generate stage/retrieve/cost scripts + manifest (with drift guard)
#   guard     assert no wind direction in the retrieves
#   cost      list,output=cost precheck (validates requests + tape counts)
#   fetch     stage -> retrieve (paired, SLURM dependency), wait, verify counts
#   means     compute AN daily/monthly means, then stamp template-8 headers
#   fcmeans   compute the 27 FC monthly means (23 accumulated + 4 instantaneous)
#   archive   GENERATE the nhx archive script (nhx submits it; see below)
#
# Privilege separation: this driver runs as YOU and does gen..means. The archive
# stage only GENERATES archive_<period>_as_nhx.sh -- it does not archive. nhx (the
# only account with marser write rights) submits that script. So no stage here
# needs elevated rights, and "who archived" is always nhx.
#
# Design: each stage is a function that fails loudly and records progress to a
# shared ledger, so work is resumable and safe for several people at once.

set -uo pipefail

# --------------------------------------------------------------------------
# Config (override via config/fill.conf or environment)
# --------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/.." && pwd)"
CONF="${FILL_CONF:-$REPO_ROOT/config/fill.conf}"
[ -f "$CONF" ] && . "$CONF"

: "${FILLROOT:=${SCRATCH:-/tmp}/mars-pull/carra1}"   # per-period work dirs
: "${CONFIG_YML:=$REPO_ROOT/mars_scr/arxiv_fields.yml}"
: "${PRODUCTS:=$REPO_ROOT/config/moda_products_carra1.tsv}"  # product matrix
: "${GEN:=$REPO_ROOT/mars_scr/gen_mars_fetch.py}"
: "${GUARD:=$REPO_ROOT/tools/assert_no_winddir.sh}"
: "${MEANS:=$REPO_ROOT/means_scr/calc_means_clean.py}"
: "${STAMP:=$REPO_ROOT/means_scr/stamp_monthly_mean_an.py}"
: "${MEANS_SBATCH:=$REPO_ROOT/bin/means_calc.sbatch}"   # compute+stamp batch job
: "${FC_SBATCH:=$REPO_ROOT/bin/fc_means.sbatch}"         # FC accumulated+instantaneous job
: "${GMBIN:=$REPO_ROOT/src/grib_mean.x}"
: "${LEVTYPES:=sfc,sol,pl,ml,hl}"
: "${LEDGER:=$FILLROOT/ledger.csv}"             # shared multi-person state

STAGES=(gen guard cost fetch means fcmeans archive)

# --------------------------------------------------------------------------
# Args
# --------------------------------------------------------------------------
PERIOD=""; ORIGIN=""; FROM=""; TO="archive"
while [ $# -gt 0 ]; do
  case "$1" in
    --from) FROM="$2"; shift 2;;
    --to)   TO="$2"; shift 2;;
    *) if [ -z "$PERIOD" ]; then PERIOD="$1"; elif [ -z "$ORIGIN" ]; then ORIGIN="$1"; fi; shift;;
  esac
done
[[ "$PERIOD" =~ ^[0-9]{6}$ ]] || { echo "usage: $0 PERIOD(YYYYMM) ORIGIN [--from S] [--to S]" >&2; exit 2; }
[ -n "$ORIGIN" ] || { echo "ORIGIN required (no-ar-cw | no-ar-ce)" >&2; exit 2; }

WORK="$FILLROOT/$ORIGIN/$PERIOD"
LOG="$WORK/fill.log"
mkdir -p "$WORK"

# --------------------------------------------------------------------------
# Group-readable work: fetch output lives in the owner's $SCRATCH, but nhx
# (for archiving) and other group members (for resume) must read it. All the
# fill users and nhx share groups (dk/hirlam/accord/cxrrea) and scratch is
# group-traversable, so group-read is enough -- no hpcperm copy, no world
# exposure. This makes files g+r regardless of the owner's umask.
# --------------------------------------------------------------------------
ensure_group_readable() { chmod -R g+rX "$WORK" 2>/dev/null || true; }

# --------------------------------------------------------------------------
# Ledger: one row per (period,origin). Columns:
#   period,origin,status,stage,owner,workdir,updated
# status: running | done | failed ; stage: last stage attempted.
# --------------------------------------------------------------------------
_ledger_init() { [ -f "$LEDGER" ] || echo "period,origin,status,stage,owner,workdir,updated" > "$LEDGER"; }
_ledger_set() {  # status stage
  _ledger_init
  local status="$1" stage="$2" now; now="$(date -Is)"
  local tmp; tmp="$(mktemp)"
  grep -v "^$PERIOD,$ORIGIN," "$LEDGER" > "$tmp" 2>/dev/null || true
  echo "$PERIOD,$ORIGIN,$status,$stage,$USER,$WORK,$now" >> "$tmp"
  mv "$tmp" "$LEDGER"
  chmod g+rw "$LEDGER" 2>/dev/null || true
}
_claim() {
  _ledger_init
  local row; row="$(grep "^$PERIOD,$ORIGIN," "$LEDGER" 2>/dev/null || true)"
  if [ -n "$row" ]; then
    local st ow; st="$(echo "$row" | cut -d, -f3)"; ow="$(echo "$row" | cut -d, -f5)"
    if [ "$st" = "running" ] && [ "$ow" != "$USER" ]; then
      echo "REFUSE: $PERIOD/$ORIGIN is 'running' under $ow (per ledger). " \
           "Coordinate or clear the row before retrying." >&2
      exit 1
    fi
  fi
}

log() { echo "[$(date -Is)] $*" | tee -a "$LOG" >&2; }
die() { log "FAILED at stage '$1': $2"; _ledger_set failed "$1"; exit 1; }

# --------------------------------------------------------------------------
# Stages
# --------------------------------------------------------------------------
stage_gen() {
  log "gen: generating fetch scripts for $PERIOD $ORIGIN (with drift guard)"
  python3 "$GEN" --period "$PERIOD" --origin "$ORIGIN" \
      --config "$CONFIG_YML" --products "$PRODUCTS" --outdir "$WORK" --cost \
      >>"$LOG" 2>&1 || die gen "gen_mars_fetch.py failed (drift guard or write)"
  ensure_group_readable
}

stage_guard() {
  log "guard: checking no wind direction in retrieves"
  bash "$GUARD" "$WORK"/retrieve1.sh "$WORK"/retrieve2.sh "$WORK"/retrieve3.sh \
      >>"$LOG" 2>&1 || die guard "wind direction present in a retrieve"
}

stage_cost() {
  log "cost: list,output=cost precheck (no tape)"
  for g in 1 2 3; do
    bash "$WORK/cost${g}.sh" >>"$LOG" 2>&1 || die cost "cost${g}.sh failed"
  done
}

stage_fetch() {
  log "fetch: paired stage->retrieve via SLURM dependency"
  ( cd "$WORK" || die fetch "cannot cd $WORK"
    jids=()
    for g in 1 2 3; do
      sj=$(sbatch --parsable "stage${g}.sh") || die fetch "sbatch stage${g} failed"
      rj=$(sbatch --parsable --dependency=afterok:"$sj" "retrieve${g}.sh") \
          || die fetch "sbatch retrieve${g} failed"
      jids+=("$rj")
      log "  group $g: stage $sj -> retrieve $rj"
    done
    log "  waiting for retrieves: ${jids[*]}"
    while squeue -h -j "$(IFS=,; echo "${jids[*]}")" 2>/dev/null | grep -q .; do
      sleep 60
    done
  ) || die fetch "fetch subshell failed"

  log "fetch: verifying retrieved field counts against manifest"
  verify_fetch || die fetch "retrieved counts do not match manifest (see log)"
  ensure_group_readable
  log "fetch: OK"
}

verify_fetch() {
  local got exp
  got=$(grep -h "number_of_fields" "$WORK"/mars_ret_*.out 2>/dev/null \
        | grep -oE "[0-9]+" | paste -sd+ | bc 2>/dev/null)
  exp=$(python3 -c "import yaml;print(yaml.safe_load(open('$WORK/expect_manifest.yml'))['total_expect'])" 2>/dev/null)
  log "  retrieved total=${got:-?}  manifest expect=${exp:-?}"
  [ -n "$got" ] && [ -n "$exp" ] && [ "$got" = "$exp" ]
}

# --- means: compute AN monthly means, then stamp template-8 headers --------
# AN-only (the non-accumulated products). The accumulated/FC products (precip,
# fluxes, min/max) are a separate stage still to be built; this stage produces
# and stamps the analysis monthly means, which validate byte-for-byte against
# the archive (values + header).
#
# Runs as a SLURM job (means_calc.sbatch does compute + stamp) rather than inline
# on the login node: the upper-air levels read hundreds of GB, which must not run
# on the login node and must survive logout. The driver submits and waits on it,
# exactly like stage_fetch. The one batch script is the single compute+stamp path
# (sbatch-by-hand and driver use it identically).
stage_means() {
  log "means: computing + stamping AN monthly means via SLURM (levtypes=$LEVTYPES)"
  [ -x "$GMBIN" ] || die means "grib_mean.x missing/zero: $GMBIN (build: cd src && ./compile_aa.sh)"
  [ -f "$PRODUCTS" ] || die means "product matrix missing: $PRODUCTS"
  [ -f "$MEANS_SBATCH" ] || die means "means batch script missing: $MEANS_SBATCH"

  ( cd "$WORK" || die means "cannot cd $WORK"
    # pass PERIOD/ORIGIN/LEVTYPES as args; REPO auto-derives in the job, and
    # FILLROOT/PRODUCTS are exported so the job uses this driver's paths.
    jid=$(FILLROOT="$FILLROOT" PRODUCTS="$PRODUCTS" \
          sbatch --parsable --export=ALL,FILLROOT="$FILLROOT",PRODUCTS="$PRODUCTS" \
                 "$MEANS_SBATCH" "$PERIOD" "$ORIGIN" "$LEVTYPES") \
        || die means "sbatch means_calc failed"
    log "  means job $jid submitted; waiting"
    while squeue -h -j "$jid" 2>/dev/null | grep -q .; do sleep 60; done
    # job state after it leaves the queue
    local st
    st=$(sacct -n -j "$jid" -o State 2>/dev/null | head -1 | tr -d ' ')
    log "  means job $jid final state: ${st:-unknown}"
    case "$st" in COMPLETED) : ;; *) die means "means job $jid did not COMPLETE ($st); see means_calc.$jid.out";; esac
  ) || exit 1

  ensure_group_readable
  log "means: OK (AN monthly means computed + stamped in $WORK/means)"
}

# --- fcmeans: the 27 FC sfc monthly means, as a SLURM job --------------------
# 23 accumulated products (daily sums, monthly mean, 3-range template 8) and 4
# instantaneous products (T+3 daily means, monthly mean, single-range template 8),
# computed locally from FC_ACC_SFC_/FC_INSTA_SFC_<period>.grb, which the fetch
# stage retrieves right after staging the surface group. No MARS requests here.
# Output: mon_mean.fc.* in $WORK/means.
stage_fcmeans() {
  log "fcmeans: computing FC monthly means via SLURM"
  [ -x "$GMBIN" ] || die fcmeans "grib_mean.x missing: $GMBIN"
  [ -f "$FC_SBATCH" ] || die fcmeans "fc batch script missing: $FC_SBATCH"
  ( cd "$WORK" || die fcmeans "cannot cd $WORK"
    jid=$(sbatch --parsable --export=ALL,FILLROOT="$FILLROOT" \
                 "$FC_SBATCH" "$PERIOD" "$ORIGIN") \
        || die fcmeans "sbatch fc_means failed"
    log "  fc means job $jid submitted; waiting"
    while squeue -h -j "$jid" 2>/dev/null | grep -q .; do sleep 60; done
    local st
    st=$(sacct -n -j "$jid" -o State 2>/dev/null | head -1 | tr -d ' ')
    log "  fc means job $jid final state: ${st:-unknown}"
    case "$st" in COMPLETED) : ;; *) die fcmeans "fc means job $jid did not COMPLETE ($st); see fc_means.$jid.out";; esac
  ) || exit 1
  ensure_group_readable
  log "fcmeans: OK (FC monthly means in $WORK/means)"
}

# --- archive: GENERATE the nhx-run archive script (does not archive) --------
# Produces $WORK/archive_<period>_<origin>_as_nhx.sh. nhx submits it. One mars
# archive per stamped AN monthly-mean file, each with EXPECT=1 (a monthly mean is
# one field), class/stream/type set to the moda an product, SOURCE the stamped
# file. Wind direction is already absent (never meaned); a guard re-checks.
stage_archive() {
  log "archive: generating nhx archive script (not archiving here)"
  local ascript="$WORK/archive_${PERIOD}_${ORIGIN}_as_nhx.sh"
  local date1="${PERIOD}01"
  local means="$WORK/means"

  [ -f "$PRODUCTS" ] || die archive "product matrix missing: $PRODUCTS"

  # Allowed AN products, as "<levtype> <param>" lines, from the matrix. The
  # archive must contain ONLY real moda an products -- never statics (172/173/
  # 228002) or anything the means dir happens to hold. This is the belt to the
  # means stage's braces: even if a non-product got meaned and stamped, it is
  # not archived.
  local allow; allow="$(awk -F'\t' '$1!="levtype"{print $2" "$1" "$3}' "$PRODUCTS")"
  _is_product() {  # type levtype param -> 0 if an archived moda product
    printf '%s\n' "$allow" | grep -qxF "$1 $2 $3"
  }

  shopt -s nullglob
  local files=( "$means"/mon_mean.an.*."$PERIOD".grib2 "$means"/mon_mean.fc.*."$PERIOD".grib2 )
  shopt -u nullglob
  [ "${#files[@]}" -gt 0 ] || die archive "no monthly means in $means"

  {
    echo "#!/usr/bin/env bash"
    echo "#SBATCH --job-name=carra1_archive_${PERIOD}"
    echo "#SBATCH --output=%x.%j.out"
    echo "#SBATCH --error=%x.%j.out"
    echo "# GENERATED by fill_period.sh for $PERIOD $ORIGIN -- RUN AS nhx."
    echo "# Archives the stamped AN monthly means to marser. One archive per"
    echo "# field, EXPECT=1 each. Source files are group-readable in another"
    echo "# user's scratch; nhx reads them directly (shared groups)."
    echo "set -euo pipefail"
    echo "module load ecmwf-toolbox"
    echo
    echo "# refuse wind direction defensively (should never be present)"
    echo 'for f in '"$means"'/mon_mean.an.260260.*.grib2 '"$means"'/mon_mean.an.3031.*.grib2; do'
    echo '  [ -e "$f" ] && { echo "REFUSE: wind-dir mean present: $f" >&2; exit 1; }'
    echo "done"
    echo
    for f in "${files[@]}"; do
      # name: mon_mean.<type>.<param>.<lev>.<period>.grib2
      local base typ param lev
      base="$(basename "$f")"
      typ="$(echo "$base" | cut -d. -f2)"
      param="$(echo "$base" | cut -d. -f3)"
      lev="$(echo "$base" | cut -d. -f4)"
      # skip the deferred renamed products if they somehow appear
      case "$param" in 235244|263006) echo "echo 'skip deferred $param'"; continue;; esac
      # archive ONLY real moda an products: skip statics / non-products that may
      # be present in the means dir (e.g. 172/173/228002 over-fetched & meaned).
      if ! _is_product "$typ" "$lev" "$param"; then
        log "  archive: skipping non-product mean $base (not in matrix)"
        continue
      fi
      echo "mars <<EOF"
      echo "archive,"
      echo "    class    = rr,"
      echo "    expver   = prod,"
      echo "    origin   = $ORIGIN,"
      echo "    levtype  = $lev,"
      echo "    param    = $param,"
      echo "    date     = $date1,"
      echo "    stream   = moda,"
      echo "    type     = $typ,"
      echo "    expect   = 1,"
      echo "    source   = \"$f\""
      echo "EOF"
    done
    echo
    echo "echo 'archive complete for $PERIOD $ORIGIN'"
  } > "$ascript"
  chmod g+rX "$ascript" 2>/dev/null || true
  ensure_group_readable
  log "archive: wrote $ascript"
  log "archive: NEXT STEP -- hand this to nhx to submit:  sbatch $ascript"
}

# --------------------------------------------------------------------------
# Driver: run stages from FROM to TO
# --------------------------------------------------------------------------
_claim
_ledger_set running "${FROM:-gen}"

started=0
for s in "${STAGES[@]}"; do
  if [ -n "$FROM" ] && [ "$started" -eq 0 ]; then
    [ "$s" = "$FROM" ] && started=1 || continue
  fi
  _ledger_set running "$s"
  "stage_$s"
  if [ "$s" = "$TO" ]; then
    log "reached --to '$TO'; stopping"
    _ledger_set done "$s"
    exit 0
  fi
done
_ledger_set done "${STAGES[-1]}"