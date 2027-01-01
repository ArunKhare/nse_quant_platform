"""Print a read-only snapshot of governed market-data writer ownership."""

from __future__ import annotations

from nse_quant.core.settings import get_settings
from nse_quant.data_platform import json_codec
from nse_quant.ops.market_data_writer_ownership import inspect_market_data_writer_ownership


def main() -> int:
    settings = get_settings()
    data_root = settings.medallion.root_path.expanduser().parent
    report = inspect_market_data_writer_ownership(
        data_root=data_root,
        medallion_root=settings.medallion.root_path,
    )
    print(json_codec.dumps_pretty(report))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
