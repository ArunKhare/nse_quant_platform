"""Compatibility entry point for strict whole-session reconciliation.

Without --session, this wrapper reconciles all discovered sessions. It no
longer relies on a static list of session IDs or expected seal counts.
"""

from __future__ import annotations

import sys

from nse_quant.data_platform.journal_recovery import main


if __name__ == "__main__":
    arguments = sys.argv[1:]
    if "--session" not in arguments and "--all" not in arguments:
        arguments = ["--all", *arguments]
    raise SystemExit(main(["reconcile", *arguments]))
