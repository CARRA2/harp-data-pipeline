#!/usr/bin/env bash
#SBATCH --job-name=month_verify
#SBATCH --qos=nf
#SBATCH --time=06:00:00
#SBATCH --mem=4G
#SBATCH --cpus-per-task=4
#SBATCH --output=%x.%j.out
#SBATCH --error=%x.%j.out
#
# month_verify.sbatch PERIOD ORIGIN - after the three retrieves of a month:
# count the fields in every retrieved file and compare with expect_manifest.yml.
#   all present          -> exit 0
#   some fields missing  -> exit 0, noted (source data missing in MARS; the
#                           27-day rule and the archive step deal with it)
#   a file missing/empty -> exit 1: the month's compute jobs are cancelled and
#                           the finish job marks it failed (retry later)
# Writes $WORK/fetch_counts.txt.

set -uo pipefail
PERIOD="${1:?PERIOD}"; ORIGIN="${2:?ORIGIN}"
: "${FILLROOT:=${SCRATCH:?}/mars-pull/carra1}"
W="$FILLROOT/$ORIGIN/$PERIOD"
module load ecmwf-toolbox python3

python3 - "$W" <<'PY' | tee "$W/fetch_counts.txt"
import subprocess, sys, yaml
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
w = Path(sys.argv[1])
m = yaml.safe_load((w / "expect_manifest.yml").read_text())
empty = short = 0

def count(target):          # grib_count reads the whole file: run the files in parallel
    f = w / target
    if not (f.exists() and f.stat().st_size):
        return 0
    r = subprocess.run(["grib_count", str(f)], capture_output=True, text=True)
    return int(r.stdout.split()[0]) if r.returncode == 0 and r.stdout.strip() else 0

blocks = sorted(m["blocks"].items())
with ThreadPoolExecutor(max_workers=4) as ex:
    counts = dict(zip([n for n, _ in blocks], ex.map(count, [b["target"] for _, b in blocks])))
for name, b in blocks:
    got = counts[name]
    exp = int(b["expect"])
    flag = "OK" if got == exp else ("EMPTY" if got == 0 else "SHORT")
    empty += got == 0
    short += 0 < got < exp
    print(f"  {name:14s} {b['target']:24s} got {got:7d}  expect {exp:7d}  {flag}")
print(f"RESULT empty={empty} short={short}")
sys.exit(1 if empty else 0)
PY
rc=${PIPESTATUS[0]}
echo "fetched $(date -Is): $(tail -1 "$W/fetch_counts.txt")" > "$W/month.status"
exit "$rc"
