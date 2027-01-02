"""Compatibility entry point for the unified read-only capture/audit inspection."""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    raise SystemExit(main(["inspect", *sys.argv[1:]]))
