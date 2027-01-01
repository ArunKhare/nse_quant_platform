from __future__ import annotations

import argparse
import sys
from pathlib import Path

from nse_quant.data_platform.bronze_parity import DEFAULT_PAYLOAD_FORMAT, verify_session_parity
from nse_quant.data_platform.json_codec import dumps_pretty

DEFAULT_DB = Path(r"C:\Projects\nse_quant_platform\data\medallion\medallion.duckdb")
DEFAULT_SESSION_ID = "8f4a8cde2c0e417b93d80352045c7452"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify bronze.event_variants_unified vs silver.market_observations parity."
    )
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--session-id", default=DEFAULT_SESSION_ID)
    parser.add_argument("--payload-format", default=DEFAULT_PAYLOAD_FORMAT)
    parser.add_argument("--sample-limit", type=int, default=10)
    parser.add_argument("--parquet-root", type=Path, default=None)
    args = parser.parse_args()

    report = verify_session_parity(
        db_path=args.db,
        session_id=args.session_id,
        payload_format=args.payload_format,
        sample_limit=args.sample_limit,
        parquet_root=args.parquet_root,
    )
    print(dumps_pretty(report, sort_keys=False))
    return 0 if report["compaction_safe"] else 1


if __name__ == "__main__":
    sys.exit(main())
