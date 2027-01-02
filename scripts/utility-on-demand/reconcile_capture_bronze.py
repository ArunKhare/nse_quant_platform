"""Compatibility entry point for strict Journal/Bronze/Silver reconciliation."""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    raise SystemExit(main(["reconcile", *sys.argv[1:]]))
