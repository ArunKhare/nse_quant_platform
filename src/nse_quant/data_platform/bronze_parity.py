from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze_parquet_reader import source_identity_preserved

DEFAULT_PAYLOAD_FORMAT = "kite_decoded_tick_json@1"


def _has_column(conn: duckdb.DuckDBPyConnection, schema: str, table: str, column: str) -> bool:
    row = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.columns
        WHERE table_schema = ? AND table_name = ? AND column_name = ?
        """,
        [schema, table, column],
    ).fetchone()
    return bool(row and row[0] > 0)


def _fetchone_row(
    conn: duckdb.DuckDBPyConnection,
    sql: str,
    params: list[object] | None = None,
) -> tuple[Any, ...]:
    row = conn.execute(sql, params or []).fetchone()
    if row is None:
        raise RuntimeError("Expected aggregate row from DuckDB, got None")
    return row


def verify_session_parity(
    db_path: Path,
    session_id: str,
    payload_format: str,
    sample_limit: int = 10,
    *,
    parquet_root: Path | None = None,
) -> dict[str, object]:
    with duckdb.connect(str(db_path), read_only=True) as conn:
        return check_session_parity(
            conn, session_id, parquet_root or db_path.parent / "bronze_parquet", payload_format, sample_limit
        )


def check_session_parity(
    conn: duckdb.DuckDBPyConnection,
    session_id: str,
    parquet_root: Path,
    payload_format: str = DEFAULT_PAYLOAD_FORMAT,
    sample_limit: int = 10,
) -> dict[str, object]:
    bronze_total, bronze_distinct_events, bronze_sources = _fetchone_row(
        conn,
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT capture_event_id),
            LIST(DISTINCT source)
        FROM "bronze"."event_variants_unified"
        WHERE capture_session_id = ?
          AND payload_format = ?
        """,
        [session_id, payload_format],
    )

    silver_has_session_col = _has_column(conn, "silver", "market_observations", "capture_session_id")
    silver_has_event_col = _has_column(conn, "silver", "market_observations", "capture_event_id")

    if silver_has_session_col:
        silver_total, silver_distinct_events = _fetchone_row(
            conn,
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT capture_event_id)
            FROM "silver"."market_observations"
            WHERE capture_session_id = ?
            """,
            [session_id],
        )

        missing_in_silver = int(
            _fetchone_row(
                conn,
                """
            SELECT COUNT(*)
            FROM (
                SELECT DISTINCT capture_event_id
                FROM "bronze"."event_variants_unified"
                WHERE capture_session_id = ?
                  AND payload_format = ?
            ) b
            LEFT JOIN (
                SELECT DISTINCT capture_event_id
                FROM "silver"."market_observations"
                WHERE capture_session_id = ?
            ) s
              ON b.capture_event_id = s.capture_event_id
            WHERE s.capture_event_id IS NULL
            """,
                [session_id, payload_format, session_id],
            )[0]
        )

        extra_in_silver = int(
            _fetchone_row(
                conn,
                """
            SELECT COUNT(*)
            FROM (
                SELECT DISTINCT capture_event_id
                FROM "silver"."market_observations"
                WHERE capture_session_id = ?
            ) s
            LEFT JOIN (
                SELECT DISTINCT capture_event_id
                FROM "bronze"."event_variants_unified"
                WHERE capture_session_id = ?
                  AND payload_format = ?
            ) b
              ON s.capture_event_id = b.capture_event_id
            WHERE b.capture_event_id IS NULL
            """,
                [session_id, session_id, payload_format],
            )[0]
        )

        sample_missing = [
            r[0]
            for r in conn.execute(
                """
                SELECT DISTINCT b.capture_event_id
                FROM "bronze"."event_variants_unified" b
                LEFT JOIN "silver"."market_observations" s
                  ON s.capture_session_id = b.capture_session_id
                 AND s.capture_event_id = b.capture_event_id
                WHERE b.capture_session_id = ?
                  AND b.payload_format = ?
                  AND s.capture_event_id IS NULL
                LIMIT ?
                """,
                [session_id, payload_format, sample_limit],
            ).fetchall()
        ]
    elif silver_has_event_col:
        silver_total, silver_distinct_events = _fetchone_row(
            conn,
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT s.capture_event_id)
            FROM "silver"."market_observations" s
            INNER JOIN (
                SELECT DISTINCT capture_event_id
                FROM "bronze"."event_variants_unified"
                WHERE capture_session_id = ?
                  AND payload_format = ?
            ) b
              ON s.capture_event_id = b.capture_event_id
            """,
            [session_id, payload_format],
        )
        missing_in_silver = int(bronze_distinct_events) - int(silver_distinct_events)
        extra_in_silver = 0
        sample_missing = []
    else:
        raise RuntimeError("silver.market_observations lacks capture_session_id and capture_event_id columns")

    bronze_total_i = int(bronze_total or 0)
    bronze_distinct_i = int(bronze_distinct_events or 0)
    silver_total_i = int(silver_total or 0)
    silver_distinct_i = int(silver_distinct_events or 0)
    missing_i = int(missing_in_silver or 0)
    extra_i = int(extra_in_silver or 0)

    parity_ok = (
        bronze_total_i > 0
        and silver_total_i > 0
        and bronze_distinct_i == silver_distinct_i
        and missing_i == 0
        and extra_i == 0
    )

    duplicate_free = bronze_total_i == bronze_distinct_i and silver_total_i == silver_distinct_i
    try:
        identity_ok = source_identity_preserved(conn, parquet_root, session_id)
    except (ValueError, OSError, duckdb.Error):
        identity_ok = False
    return {
        "session_id": session_id,
        "payload_format": payload_format,
        "bronze_unified": {
            "rows": bronze_total_i,
            "distinct_capture_event_id": bronze_distinct_i,
            "duplicate_rows": bronze_total_i - bronze_distinct_i,
            "sources": sorted(bronze_sources or []),
        },
        "silver_market_observations": {
            "rows": silver_total_i,
            "distinct_capture_event_id": silver_distinct_i,
            "duplicate_rows": silver_total_i - silver_distinct_i,
            "scoped_by_session_column": silver_has_session_col,
        },
        "diff": {
            "missing_in_silver_distinct_events": missing_i,
            "extra_in_silver_distinct_events": extra_i,
            "sample_missing_event_ids": sample_missing,
        },
        "parity_ok": parity_ok,
        "duplicate_free": duplicate_free,
        "source_identity_preserved": identity_ok,
        "compaction_safe": parity_ok and duplicate_free and identity_ok and silver_has_session_col,
    }
