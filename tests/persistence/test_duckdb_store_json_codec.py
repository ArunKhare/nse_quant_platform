from __future__ import annotations

import json
from datetime import date
from decimal import Decimal

from nse_quant.persistence.duckdb_store import DuckDBStore, _as_json_object


def test_duckdb_store_json_codec_preserves_legacy_default_str_format(tmp_path):
    store = DuckDBStore(tmp_path / "duckdb-store-json-codec.duckdb")
    metrics = {"captured_value": Decimal("12.340"), "nested": {"count": 2}}

    try:
        store.write_daily_iv_regime(
            trade_date=date(2026, 12, 12),
            underlying="NIFTY",
            iv_level="HIGH_IV",
            iv_term_regime="CONTANGO",
            iv_skew_regime="NORMAL_SKEW",
            iv_regime="HIGH_IV_CONTANGO_NORMAL_SKEW",
            metrics=metrics,
        )
        stored = store.conn.execute(
            "SELECT CAST(metrics AS VARCHAR) FROM daily_iv_regime WHERE symbol = 'NIFTY'"
        ).fetchone()[0]

        assert stored == json.dumps(metrics, default=str)
        assert _as_json_object(stored) == {
            "captured_value": "12.340",
            "nested": {"count": 2},
        }
    finally:
        store.close()


def test_as_json_object_retains_duckdb_parsed_values_and_safe_fallback():
    parsed = {"already": "decoded"}

    assert _as_json_object(parsed) is parsed
    assert _as_json_object('{"value": 1}') == {"value": 1}
    assert _as_json_object("{invalid") == {}
    assert _as_json_object(None) == {}
