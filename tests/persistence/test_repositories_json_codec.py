from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal

from nse_quant.persistence.duckdb_store import DuckDBStore
from nse_quant.persistence.repositories import DecisionRepository


def test_decision_repository_preserves_legacy_default_str_json(tmp_path):
    store = DuckDBStore(tmp_path / "decision-repository-codec.duckdb")
    repository = DecisionRepository(store.conn)
    payload = {
        "captured_at": datetime(2026, 12, 12, 9, 30, tzinfo=UTC),
        "session_date": date(2026, 12, 12),
        "notional": Decimal("123.450"),
        7: "integer-key",
    }

    try:
        decision_id = repository.save_decision(
            run_id="codec-run",
            decision_type="codec_compatibility_test",
            proposal=None,
            payload=payload,
        )
        stored = store.conn.execute(
            "SELECT payload FROM decisions WHERE decision_id = ?",
            [decision_id],
        ).fetchone()[0]

        assert stored == json.dumps(payload, default=str)
        assert json.loads(stored) == {
            "captured_at": "2026-12-12 09:30:00+00:00",
            "session_date": "2026-12-12",
            "notional": "123.450",
            "7": "integer-key",
        }
    finally:
        store.close()
