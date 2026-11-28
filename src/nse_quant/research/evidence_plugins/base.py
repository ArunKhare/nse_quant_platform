"""Base contracts for decision-evidence plugins."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class DecisionContext:
    run_id: str
    symbol: str
    ts: datetime
    features: Any
    snapshot: Any
    iv_history_count: int
    current_regime: str | None
    effective_regimes: list[str]
    regime_policy: dict[str, Any] | None
    spot_instrument_token: int


def has_table(conn: Any, table_name: str) -> bool:
    """Return whether a table is present in the active DuckDB schema."""
    row = conn.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = current_schema()
          AND table_name = ?
        LIMIT 1
        """,
        [table_name],
    ).fetchone()
    return row is not None


@runtime_checkable
class EvidencePlugin(Protocol):
    name: str

    def build(self, context: DecisionContext) -> dict[str, Any]:
        """Build one observational evidence payload."""
