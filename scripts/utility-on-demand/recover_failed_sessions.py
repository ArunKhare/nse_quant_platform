"""Compatibility entry point for evidence-preserving FAILED-to-INTERRUPTED recovery."""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    raise SystemExit(main(["recover", *sys.argv[1:]]))
