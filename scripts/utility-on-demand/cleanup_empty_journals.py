"""Compatibility entry point for safe empty-journal directory cleanup."""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    raise SystemExit(main(["cleanup", *sys.argv[1:]]))
