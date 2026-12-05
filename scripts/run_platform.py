"""Quarantined legacy combined paper-loop and dashboard entry point.

Run the supported receipt-confirmed paper loop and dashboard as separate
processes. This compatibility runner constructs the monolithic DuckDBStore
path and is not permitted to start.
"""

from __future__ import annotations


def main() -> int:
    """Reject use of the retired combined compatibility runner."""
    raise RuntimeError(
        "legacy platform runner quarantined: it uses the monolithic "
        "DuckDBStore and bypasses the receipt-confirmed Medallion context. "
        "Use 'uv run python scripts/run_paper_loop.py' for paper-loop operation "
        "and 'uv run python scripts/run_dashboard.py' for the dashboard."
    )


if __name__ == "__main__":
    raise SystemExit(main())
