"""Compatibility entry point for isolated stale Medallion parent-attempt repair."""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    raise SystemExit(main(["repair-audit", *sys.argv[1:]]))
