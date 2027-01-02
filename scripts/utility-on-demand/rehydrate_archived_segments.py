"""Compatibility entry point for verified cold journal archive rehydration."""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    raise SystemExit(main(["rehydrate", *sys.argv[1:]]))
