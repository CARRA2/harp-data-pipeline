#!/usr/bin/env python3
"""What one month needs fetched and computed, from its census report.

    month_needs.py GAPS_YML      (e.g. $CENSUS/gaps_no-ar-ce_199501.yml)

Prints three lines for run_months.sh:
    blocks=an_sfc,fc_sfc_acc,fc_sfc_insta   retrieve blocks (gen_mars_fetch --only-blocks)
    levtypes=sfc                            AN level types to compute (means_calc jobs)
    fc=1                                    FC products to compute (fc_means job)

A level type with any producible AN gap (daily or monthly) is fetched for the
whole month: monthly means need every day. Any producible FC gap fetches both FC
input blocks (fc_means computes all FC products together; the instantaneous
block is small). Nothing producible missing: blocks= (empty).
"""
from __future__ import annotations

import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from worklist import producible  # noqa: E402  (same product rules as the runner)

ORDER = ["sfc", "sol", "pl", "hl", "ml"]


def needs(report: dict) -> tuple[list[str], list[str], bool]:
    levs, fc = set(), False
    for i in report["missing"]:
        if not producible(i):
            continue
        if i["type"] == "an":
            levs.add(i["levtype"])
        else:
            fc = True
    levtypes = [lt for lt in ORDER if lt in levs]
    blocks = [f"an_{lt}" for lt in levtypes] + (["fc_sfc_acc", "fc_sfc_insta"] if fc else [])
    return blocks, levtypes, fc


def main() -> int:
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    blocks, levtypes, fc = needs(yaml.safe_load(Path(sys.argv[1]).read_text()))
    print(f"blocks={','.join(blocks)}")
    print(f"levtypes={','.join(levtypes)}")
    print(f"fc={int(fc)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
