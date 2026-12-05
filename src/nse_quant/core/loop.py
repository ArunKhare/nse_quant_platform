"""Quarantined legacy paper-loop compatibility entry point.

The supported paper-loop runner consumes receipt-confirmed published Medallion
context. This legacy runner constructs the monolithic DuckDBStore path and is
not permitted to start.
"""

from __future__ import annotations


def main() -> int:
    """Reject use of the retired monolithic compatibility runner."""
    raise RuntimeError(
        "legacy core runner quarantined: this entry point uses the monolithic "
        "DuckDBStore and bypasses the receipt-confirmed Medallion context. "
        "Use 'uv run python scripts/run_paper_loop.py' for paper-loop operation; "
        "use 'uv run python scripts/run_dashboard.py' for the dashboard."
    )


if __name__ == "__main__":
    raise SystemExit(main())
