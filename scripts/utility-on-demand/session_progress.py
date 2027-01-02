"""Compatibility entry point for evidence-based journal ingestion progress."""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    raise SystemExit(main(["progress", *sys.argv[1:]]))
