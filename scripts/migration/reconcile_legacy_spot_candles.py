"""Read-only reconciliation of retained legacy spot candles with canonical Silver."""
from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

LEGACY_COLUMNS = (
    ("instrument_token", "BIGINT"), ("symbol", "VARCHAR"), ("interval", "VARCHAR"),
    ("ts", "TIMESTAMP WITH TIME ZONE"), ("open", "DOUBLE"), ("high", "DOUBLE"),
    ("low", "DOUBLE"), ("close", "DOUBLE"), ("volume", "BIGINT"), ("oi", "BIGINT"),
)
TARGETS = {"1m": ("silver.market_candles_1m", "1m")}
TARGET_TYPES = {
    "instrument_token": "BIGINT", "symbol": "VARCHAR", "interval": "VARCHAR",
    "candle_ts": "TIMESTAMP WITH TIME ZONE", "open": "DOUBLE", "high": "DOUBLE",
    "low": "DOUBLE", "close": "DOUBLE", "volume": "BIGINT", "oi": "BIGINT",
}


def _columns(conn: Any, table: str) -> dict[str, str]:
    parts = table.split(".")
    if len(parts) == 3:
        catalog, schema, name = parts
        rows = conn.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_catalog=? AND table_schema=? AND table_name=?",
            [catalog, schema, name],
        ).fetchall()
    elif len(parts) == 2:
        schema, name = parts
        rows = conn.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_catalog=current_database() AND table_schema=? AND table_name=?",
            [schema, name],
        ).fetchall()
    else:
        raise ValueError("TABLE_REFERENCE_INVALID")
    return {str(row[0]): str(row[1]).upper() for row in rows}


def _require_exact_columns(conn: Any, table: str,
                           expected: tuple[tuple[str, str], ...]) -> None:
    observed = _columns(conn, table)
    if tuple(observed.items()) != expected:
        # information_schema order is not guaranteed; compare the ordered source contract
        rows = conn.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_catalog=? AND table_schema=? AND table_name=? ORDER BY ordinal_position",
            table.split("."),
        ).fetchall()
        actual = tuple((str(row[0]), str(row[1]).upper()) for row in rows)
        if actual != expected:
            raise ValueError(f"SCHEMA_MISMATCH:{table}:{actual!r}")


def parse_interval_map(values: list[str]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for value in values:
        if "=" not in value:
            raise ValueError("INTERVAL_MAP_MUST_BE_LEGACY_EQUALS_CANONICAL")
        legacy, canonical = (part.strip() for part in value.split("=", 1))
        if not legacy or canonical not in TARGETS or legacy in mapping:
            raise ValueError("INTERVAL_MAP_INVALID_OR_DUPLICATED")
        mapping[legacy] = canonical
    return mapping


def _json_value(value: object) -> object:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat() if value.tzinfo else value.isoformat()
    return value


def reconcile(legacy_path: Path, medallion_path: Path,
              interval_map: dict[str, str]) -> dict[str, Any]:
    if legacy_path.resolve() == medallion_path.resolve():
        raise ValueError("LEGACY_AND_MEDALLION_DATABASES_MUST_BE_DISTINCT")
    with duckdb.connect(str(medallion_path), read_only=True) as conn:
        escaped = str(legacy_path.resolve()).replace("'", "''")
        conn.execute(f"ATTACH '{escaped}' AS legacy_db (READ_ONLY)")
        _require_exact_columns(conn, "legacy_db.main.spot_candles", LEGACY_COLUMNS)
        inventory = conn.execute(
            'SELECT "interval", count(*), count(DISTINCT instrument_token), min(ts), max(ts) '
            'FROM legacy_db.main.spot_candles GROUP BY "interval" ORDER BY "interval"'
        ).fetchall()
        intervals = [{
            "interval": row[0], "row_count": row[1], "instrument_count": row[2],
            "minimum_ts": _json_value(row[3]), "maximum_ts": _json_value(row[4]),
            "mapping": interval_map.get(str(row[0])),
            "status": "MAPPED" if str(row[0]) in interval_map else "NO_EXPLICIT_MAPPING",
        } for row in inventory]
        results: list[dict[str, Any]] = []
        for legacy_interval, canonical_interval in sorted(interval_map.items()):
            table, target_interval = TARGETS[canonical_interval]
            observed = _columns(conn, table)
            if not observed:
                raise ValueError(f"TARGET_DATASET_NOT_FOUND:{table}")
            missing_columns = {
                name: kind for name, kind in TARGET_TYPES.items()
                if observed.get(name) != kind
            }
            if missing_columns:
                raise ValueError(f"TARGET_SCHEMA_MISMATCH:{table}:{missing_columns!r}")
            query = f"""
                WITH legacy_rows AS (
                    SELECT * FROM legacy_db.main.spot_candles WHERE "interval"=?
                ),
                legacy_instruments AS (
                    SELECT DISTINCT instrument_token FROM legacy_rows
                ),
                target_rows AS (
                    SELECT t.instrument_token, t.symbol, t."interval", t.candle_ts,
                           t.open, t.high, t.low, t.close, t.volume, t.oi,
                           count(*) OVER (
                             PARTITION BY t.instrument_token, t."interval", t.candle_ts
                           ) AS revision_count
                    FROM {table} t
                    JOIN legacy_instruments i USING (instrument_token)
                    WHERE t."interval"=?
                ),
                unique_target AS (
                    SELECT * FROM target_rows WHERE revision_count=1
                )
                SELECT
                  (SELECT count(*) FROM legacy_rows),
                  (SELECT count(*) FROM target_rows),
                  (SELECT count(*) FROM target_rows WHERE revision_count>1),
                  (SELECT count(*) FROM legacy_rows l JOIN unique_target t
                    ON l.instrument_token=t.instrument_token AND l.ts=t.candle_ts),
                  (SELECT count(*) FROM legacy_rows l JOIN unique_target t
                    ON l.instrument_token=t.instrument_token AND l.ts=t.candle_ts
                    WHERE l.symbol IS NOT DISTINCT FROM t.symbol
                      AND l.open IS NOT DISTINCT FROM t.open
                      AND l.high IS NOT DISTINCT FROM t.high
                      AND l.low IS NOT DISTINCT FROM t.low
                      AND l.close IS NOT DISTINCT FROM t.close
                      AND l.volume IS NOT DISTINCT FROM t.volume
                      AND l.oi IS NOT DISTINCT FROM t.oi),
                  (SELECT count(*) FROM legacy_rows l JOIN unique_target t
                    ON l.instrument_token=t.instrument_token AND l.ts=t.candle_ts
                    WHERE l.symbol IS DISTINCT FROM t.symbol
                      OR l.open IS DISTINCT FROM t.open
                      OR l.high IS DISTINCT FROM t.high
                      OR l.low IS DISTINCT FROM t.low
                      OR l.close IS DISTINCT FROM t.close
                      OR l.volume IS DISTINCT FROM t.volume
                      OR l.oi IS DISTINCT FROM t.oi),
                  (SELECT count(*) FROM legacy_rows l LEFT JOIN unique_target t
                    ON l.instrument_token=t.instrument_token AND l.ts=t.candle_ts
                    WHERE t.instrument_token IS NULL),
                  (SELECT count(*) FROM unique_target t LEFT JOIN legacy_rows l
                    ON l.instrument_token=t.instrument_token AND l.ts=t.candle_ts
                    WHERE l.instrument_token IS NULL)
            """
            row = conn.execute(query, [legacy_interval, target_interval]).fetchone()
            if row is None:
                raise RuntimeError("CANDLE_RECONCILIATION_AGGREGATE_RETURNED_NO_ROW")
            (legacy_count, target_count, ambiguous, key_matches, exact, mismatches,
             missing, target_only) = row
            status = "PASS" if not any((ambiguous, mismatches, missing, target_only)) \
                and exact == legacy_count == target_count else "REVIEW_REQUIRED"
            results.append({
                "legacy_interval": legacy_interval, "canonical_dataset": table,
                "canonical_interval": target_interval, "legacy_row_count": legacy_count,
                "canonical_row_count": target_count,
                "ambiguous_canonical_revision_keys": ambiguous, "key_match_count": key_matches,
                "exact_value_match_count": exact, "value_mismatch_count": mismatches,
                "legacy_unmatched_count": missing, "canonical_unmatched_count": target_only,
                "status": status,
            })
    unmapped = [item for item in intervals if item["status"] != "MAPPED"]
    status = "PASS" if not unmapped and results and all(
        item["status"] == "PASS" for item in results
    ) else "REVIEW_REQUIRED"
    return {
        "report_version": "legacy-spot-candle-reconciliation@1",
        "generated_at": datetime.now(UTC).isoformat(), "status": status,
        "read_only": True, "migration_performed": False, "retirement_authorized": False,
        "legacy_database": str(legacy_path.resolve()),
        "medallion_database": str(medallion_path.resolve()),
        "legacy_interval_inventory": intervals, "reconciliation": results,
        "unmapped_intervals": [item["interval"] for item in unmapped],
        "decision_eligibility_asserted": False,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legacy-db", type=Path, required=True)
    parser.add_argument("--medallion-db", type=Path, required=True)
    parser.add_argument("--interval-map", action="append", default=[], metavar="LEGACY=1m")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = reconcile(args.legacy_db, args.medallion_db,
                       parse_interval_map(args.interval_map))
    rendered = json.dumps(report, indent=2, sort_keys=True, default=str)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
