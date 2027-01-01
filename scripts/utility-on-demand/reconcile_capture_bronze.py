"""Read-only source-journal to unified-Bronze reconciliation."""

from __future__ import annotations

import argparse
from pathlib import Path

from nse_quant.core.settings import get_settings
from nse_quant.data_platform import json_codec
from nse_quant.data_platform.capture_bronze_reconciliation import reconcile_capture_session


def main(argv: list[str] | None = None) -> int:
    settings = get_settings()
    root = settings.medallion.root_path
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-dir", type=Path, required=True)
    parser.add_argument("--medallion-db", type=Path, default=root / "medallion.duckdb")
    parser.add_argument(
        "--acknowledgement-manifest-root",
        type=Path,
        default=root / "manifests" / "capture_ingestion",
    )
    args = parser.parse_args(argv)
    try:
        result = reconcile_capture_session(
            session_dir=args.session_dir,
            medallion_db=args.medallion_db,
            acknowledgement_manifest_root=args.acknowledgement_manifest_root,
        )
    except Exception as exc:  # noqa: BLE001
        result = {
            "status": "ERROR",
            "error_type": type(exc).__name__,
            "reason": str(exc)[:512],
            "decision_eligibility_asserted": False,
        }
    print(json_codec.dumps_pretty(result))
    return 0 if result.get("status") == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
