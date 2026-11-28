"""Immutable bounded point-in-time history bundles for market-state snapshots."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

from nse_quant.core.constants import IST
from nse_quant.core.settings import Settings, get_settings
from nse_quant.market_data.market_state_publication import atomic_write_json
from nse_quant.market_data.candle_resampler import CANDLE_RESAMPLER_VERSION

MARKET_STATE_HISTORY_SCHEMA_VERSION = "market_state_history_v1"
_OPTION_HISTORY_SNAPSHOT_LIMIT = 252
_HAR_RV_SOURCE_DAYS = 550
_HAR_RV_SOURCE_LIMIT = 210_000
_DAILY_PRICE_ACTION_LIMIT = 300


class MarketStateHistoryError(ValueError):
    """Published market-state history violates its immutable contract."""


def _utc_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise MarketStateHistoryError(f"invalid_timestamp:{field}")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise MarketStateHistoryError(f"invalid_timestamp:{field}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MarketStateHistoryError(f"timezone_required:{field}")
    return parsed.astimezone(UTC)


def _relative_path(root: Path, path: Path) -> str:
    return path.resolve().relative_to(root.resolve()).as_posix()


def _resolve_manifest_path(root: Path, relative_path: Any) -> Path:
    if not isinstance(relative_path, str) or not relative_path:
        raise MarketStateHistoryError("manifest_path_missing")
    candidate = (root / relative_path).resolve()
    resolved_root = root.resolve()
    if resolved_root not in candidate.parents:
        raise MarketStateHistoryError("artifact_path_outside_root")
    return candidate


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_sql_path(path: Path) -> str:
    return str(path.resolve()).replace("\\", "/").replace("'", "''")


def _load_previous_manifest(root: Path) -> dict[str, Any] | None:
    pointer_path = _resolve_manifest_path(root, "history/latest.json")
    if not pointer_path.exists():
        return None
    try:
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise MarketStateHistoryError("previous_history_pointer_invalid") from exc
    if not isinstance(pointer, dict):
        raise MarketStateHistoryError("previous_history_pointer_invalid")
    if pointer.get("schema_version") != MARKET_STATE_HISTORY_SCHEMA_VERSION:
        raise MarketStateHistoryError("previous_history_pointer_schema_unsupported")
    if pointer.get("complete") is not True:
        raise MarketStateHistoryError("previous_history_pointer_incomplete")
    manifest_path = _resolve_manifest_path(root, pointer.get("manifest_path"))
    if not manifest_path.is_file() or _sha256(manifest_path) != pointer.get("manifest_sha256"):
        raise MarketStateHistoryError("previous_history_manifest_hash_mismatch")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise MarketStateHistoryError("previous_history_manifest_invalid") from exc
    if (
        not isinstance(manifest, dict)
        or manifest.get("schema_version") != MARKET_STATE_HISTORY_SCHEMA_VERSION
        or manifest.get("manifest_id") != pointer.get("manifest_id")
        or manifest.get("source_ts") != pointer.get("source_ts")
        or manifest.get("complete") is not True
    ):
        raise MarketStateHistoryError("previous_history_manifest_identity_mismatch")
    return manifest


def _publish_dataset(
    *,
    conn: Any,
    root: Path,
    dataset_name: str,
    query: str,
    params: list[Any],
    previous: dict[str, Any] | None,
    partition_expression: str | None = None,
    min_column: str | None = None,
    max_column: str | None = None,
) -> dict[str, Any]:
    temp_table = f"_market_state_{uuid4().hex}"
    conn.execute(f"CREATE TEMP TABLE {temp_table} AS {query}", params)
    try:
        schema_rows = conn.execute(f"PRAGMA table_info('{temp_table}')").fetchall()
        columns = [str(row[1]) for row in schema_rows]
        column_types = [str(row[2]) for row in schema_rows]
        schema_descriptor = "|".join(
            f"{name}:{column_type}"
            for name, column_type in zip(columns, column_types, strict=True)
        )
        schema_digest = hashlib.sha256(schema_descriptor.encode("utf-8")).hexdigest()
        if partition_expression is None:
            partition_keys = ["all"]
        else:
            partition_rows = conn.execute(
                f"SELECT DISTINCT {partition_expression} FROM {temp_table} ORDER BY 1"
            ).fetchall()
            partition_keys = [str(row[0]) for row in partition_rows] or ["empty"]

        previous_files = {
            str(item.get("partition_key")): item
            for item in (previous or {}).get("files", [])
            if isinstance(item, dict)
        }
        files: list[dict[str, Any]] = []

        for partition_key in partition_keys:
            if partition_expression is None or partition_key == "empty":
                where = "TRUE"
            else:
                where = f"{partition_expression} = '{partition_key}'"

            aggregate_columns = "COUNT(*)"
            if min_column is not None:
                aggregate_columns += f", MIN({min_column})"
            else:
                aggregate_columns += ", NULL"
            if max_column is not None:
                aggregate_columns += f", MAX({max_column})"
            else:
                aggregate_columns += ", NULL"
            aggregate_columns += ", BIT_XOR(HASH(TO_JSON(t)))"

            aggregate = conn.execute(
                f"SELECT {aggregate_columns} FROM {temp_table} AS t WHERE {where}"
            ).fetchone()
            row_count = int(aggregate[0] or 0)
            fingerprint = (
                f"{row_count}-{int(aggregate[3] or 0)}-{schema_digest[:12]}"
            )

            prior_file = previous_files.get(partition_key)
            if (
                prior_file is not None
                and prior_file.get("fingerprint") == fingerprint
                and prior_file.get("schema_sha256") == schema_digest
            ):
                prior_path = _resolve_manifest_path(root, prior_file.get("path"))
                if (
                    prior_path.is_file()
                    and prior_path.stat().st_size == prior_file.get("size_bytes")
                    and _sha256(prior_path) == prior_file.get("sha256")
                ):
                    files.append(dict(prior_file))
                    continue

            safe_partition = partition_key.replace(":", "-").replace("/", "-")
            artifact_dir = root / "history" / "artifacts" / dataset_name
            artifact_dir.mkdir(parents=True, exist_ok=True)
            artifact_path = artifact_dir / f"{safe_partition}-{fingerprint}.parquet"
            descriptor, temporary_name = tempfile.mkstemp(
                prefix=f".{safe_partition}.",
                suffix=".tmp.parquet",
                dir=artifact_dir,
            )
            os.close(descriptor)
            temporary_path = Path(temporary_name)
            temporary_path.unlink(missing_ok=True)
            try:
                conn.execute(
                    f"COPY (SELECT * FROM {temp_table} WHERE {where}) "
                    f"TO '{_safe_sql_path(temporary_path)}' "
                    "(FORMAT PARQUET, COMPRESSION ZSTD)"
                )
                os.replace(temporary_path, artifact_path)
            finally:
                temporary_path.unlink(missing_ok=True)

            min_value = aggregate[1]
            max_value = aggregate[2]
            file_metadata = {
                "partition_key": partition_key,
                "fingerprint": fingerprint,
                "path": _relative_path(root, artifact_path),
                "sha256": _sha256(artifact_path),
                "size_bytes": artifact_path.stat().st_size,
                "row_count": row_count,
                "min_value": min_value.isoformat() if hasattr(min_value, "isoformat") else min_value,
                "max_value": max_value.isoformat() if hasattr(max_value, "isoformat") else max_value,
                "schema_sha256": schema_digest,
            }
            files.append(file_metadata)

        row_count = sum(int(item["row_count"]) for item in files)
        min_values = [item["min_value"] for item in files if item.get("min_value") is not None]
        max_values = [item["max_value"] for item in files if item.get("max_value") is not None]
        return {
            "schema_version": f"{dataset_name}_v1",
            "complete": True,
            "row_count": row_count,
            "coverage_start": min(min_values) if min_values else None,
            "coverage_end": max(max_values) if max_values else None,
            "columns": columns,
            "column_types": column_types,
            "schema_sha256": schema_digest,
            "files": files,
        }
    finally:
        conn.execute(f"DROP TABLE IF EXISTS {temp_table}")


def publish_market_state_history(
    store: Any,
    root: Path,
    *,
    symbol: str,
    spot_instrument_token: int,
    near_expiry: date,
    source_ts: datetime,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Publish bounded Parquet history, then atomically advance its manifest pointer."""
    if source_ts.tzinfo is None or source_ts.utcoffset() is None:
        raise ValueError("market_state_history_source_ts_must_be_timezone_aware")
    source_ts = source_ts.astimezone(UTC)
    settings = settings or get_settings()
    previous_manifest = _load_previous_manifest(root)
    if previous_manifest is not None:
        previous_source_ts = _utc_timestamp(previous_manifest.get("source_ts"), "previous_source_ts")
        if source_ts < previous_source_ts:
            raise MarketStateHistoryError("market_state_history_source_watermark_regressed")
    previous_datasets = (previous_manifest or {}).get("datasets", {})

    session_date = source_ts.astimezone(IST).date()
    session_start = datetime.combine(session_date, time.min, tzinfo=IST)
    source_start = session_start - timedelta(days=_HAR_RV_SOURCE_DAYS)
    daily_cutoff = session_date
    index_symbols = sorted(set(settings.market_data.index_symbols) | {symbol})
    index_placeholders = ", ".join("?" for _ in index_symbols)

    dataset_queries: list[tuple[str, str, list[Any], str | None, str | None, str | None]] = [
        (
            "spot_candles_1m",
            """
            WITH har_window AS (
                SELECT instrument_token, symbol, interval, ts, open, high, low, close, volume, oi
                FROM spot_candles
                WHERE symbol = ? AND instrument_token = ? AND interval = '1m'
                  AND ts >= ? AND ts + INTERVAL '1 minute' <= ?
                ORDER BY ts
                LIMIT ?
            ),
            latest_plugin_window AS (
                SELECT instrument_token, symbol, interval, ts, open, high, low, close, volume, oi
                FROM spot_candles
                WHERE symbol = ? AND instrument_token = ? AND interval = '1m'
                  AND ts >= ?
                  AND ts + INTERVAL '1 minute' <= ?
                ORDER BY ts DESC
                LIMIT ?
            )
            SELECT DISTINCT instrument_token, symbol, interval, ts, open, high, low, close, volume, oi
            FROM (
                SELECT * FROM har_window
                UNION ALL
                SELECT * FROM latest_plugin_window
            )
            ORDER BY ts
            """,
            [
                symbol, spot_instrument_token, source_start, session_start,
                _HAR_RV_SOURCE_LIMIT,
                symbol, spot_instrument_token, source_start, source_ts,
                settings.evidence.plugins.multi_timeframe.history_limit,
            ],
            "strftime(ts, '%Y-%m')",
            "ts",
            "ts",
        ),
        (
            "spot_candles_day",
            """
            SELECT instrument_token, symbol, interval, ts, open, high, low, close, volume, oi
            FROM (
                SELECT instrument_token, symbol, interval, ts, open, high, low, close, volume, oi,
                       ROW_NUMBER() OVER (ORDER BY ts DESC) AS history_rank
                FROM spot_candles
                WHERE symbol = ? AND instrument_token = ? AND interval = 'day'
                  AND CAST(ts AT TIME ZONE 'Asia/Kolkata' AS DATE) < ?
            )
            WHERE history_rank <= ?
            ORDER BY ts
            """,
            [symbol, spot_instrument_token, daily_cutoff, _DAILY_PRICE_ACTION_LIMIT],
            "strftime(ts, '%Y-%m')",
            "ts",
            "ts",
        ),
        (
            "option_iv_history",
            """
            SELECT ts, atm_iv
            FROM (
                SELECT ts, AVG(iv) AS atm_iv
                FROM option_stream
                WHERE underlying = ? AND ts <= ? AND iv IS NOT NULL
                GROUP BY ts
                ORDER BY ts DESC
                LIMIT ?
            )
            ORDER BY ts
            """,
            [symbol, source_ts, settings.analytics.iv_history_limit],
            None,
            "ts",
            "ts",
        ),
        (
            "option_stream_prior",
            """
            WITH prior_snapshot AS (
                SELECT run_id, ts
                FROM option_stream
                WHERE underlying = ? AND ts < ?
                GROUP BY run_id, ts
                ORDER BY ts DESC, run_id DESC
                LIMIT 1
            )
            SELECT stream.*
            FROM option_stream AS stream
            INNER JOIN prior_snapshot AS prior
                ON stream.run_id = prior.run_id AND stream.ts = prior.ts
            WHERE stream.underlying = ?
            ORDER BY stream.instrument_token
            """,
            [symbol, source_ts, symbol],
            None,
            "ts",
            "ts",
        ),
        (
            "feature_snapshots_prior",
            """
            WITH prior_snapshot AS (
                SELECT run_id, ts
                FROM option_stream
                WHERE underlying = ? AND expiry = ? AND ts < ?
                GROUP BY run_id, ts
                ORDER BY ts DESC, run_id DESC
                LIMIT 1
            )
            SELECT features.*
            FROM feature_snapshots AS features
            INNER JOIN prior_snapshot AS prior
                ON features.run_id = prior.run_id AND features.ts = prior.ts
            WHERE features.underlying = ? AND features.expiry = ?
            """,
            [symbol, near_expiry, source_ts, symbol, near_expiry],
            None,
            "ts",
            "ts",
        ),
        (
            "underlying_iv_observations",
            """
            WITH historical AS (
                SELECT ts, underlying, expiry, iv, spot, source
                FROM (
                    SELECT ts, underlying, expiry, iv, spot, source,
                           ROW_NUMBER() OVER (
                               PARTITION BY expiry, CAST(ts AS DATE), source
                               ORDER BY ts DESC
                           ) AS observation_rank
                    FROM underlying_iv_observations
                    WHERE underlying = ? AND ts <= ?
                      AND source <> 'atm_average_live'
                )
                WHERE observation_rank = 1
            ),
            live_daily AS (
                SELECT ts, underlying, expiry, iv, spot, source
                FROM (
                    SELECT ts, underlying, expiry, iv, spot, source,
                           ROW_NUMBER() OVER (
                               PARTITION BY expiry, CAST(ts AS DATE)
                               ORDER BY ts DESC
                           ) AS observation_rank
                    FROM underlying_iv_observations
                    WHERE underlying = ? AND source = 'atm_average_live'
                      AND ts <= ?
                )
                WHERE observation_rank = 1
            ),
            live_recent AS (
                SELECT ts, underlying, expiry, iv, spot, source
                FROM (
                    SELECT ts, underlying, expiry, iv, spot, source,
                           ROW_NUMBER() OVER (PARTITION BY expiry ORDER BY ts DESC) AS observation_rank
                    FROM underlying_iv_observations
                    WHERE underlying = ? AND source = 'atm_average_live' AND ts <= ?
                )
                WHERE observation_rank <= ?
            )
            SELECT DISTINCT ts, underlying, expiry, iv, spot, source
            FROM (
                SELECT * FROM historical
                UNION ALL SELECT * FROM live_daily
                UNION ALL SELECT * FROM live_recent
            )
            """,
            [
                symbol, source_ts,
                symbol, source_ts,
                symbol, source_ts, settings.evidence.plugins.institutional_regime.iv_history_limit + 1,
            ],
            "strftime(ts, '%Y-%m')",
            "ts",
            "ts",
        ),
        (
            "daily_rv_observations",
            """
            SELECT symbol, trading_date, rv, observation_count
            FROM daily_rv_observations
            WHERE symbol = ? AND trading_date < ?
            ORDER BY trading_date
            """,
            [symbol, daily_cutoff],
            "strftime(trading_date, '%Y-%m')",
            "trading_date",
            "trading_date",
        ),
        (
            "spot_features",
            """
            SELECT *
            FROM spot_features
            WHERE symbol = ? AND ts <= ?
              AND refreshed_at IS NOT NULL
              AND refreshed_at <= ?
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ts DESC) = 1
            """,
            [symbol, source_ts, source_ts],
            None,
            "ts",
            "ts",
        ),
        (
            "market_regimes",
            f"""
            SELECT symbol, ts, trend_regime, volatility_regime, iv_regime, regime,
                   features, regime_vocabulary
            FROM market_regimes
            WHERE symbol IN ({index_placeholders})
              AND ts <= ?
              AND regime_vocabulary = 'legacy_daily_v0'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ts DESC) = 1
            """,
            [*index_symbols, source_ts],
            None,
            "ts",
            "ts",
        ),
        (
            "regime_policies",
            """
            SELECT policy_id, symbol, train_start, train_end, test_start, test_end,
                   allowed_regimes, regime_metrics, selection_status, risk_limits,
                   created_at, regime_vocabulary
            FROM regime_policies
            WHERE symbol = ? AND (created_at IS NULL OR created_at <= ?)
            """,
            [symbol, source_ts],
            None,
            "created_at",
            "created_at",
        ),
    ]

    datasets: dict[str, Any] = {}
    for name, query, params, partition_expression, min_column, max_column in dataset_queries:
        dataset = _publish_dataset(
            conn=store.conn,
            root=root,
            dataset_name=name,
            query=query,
            params=params,
            previous=previous_datasets.get(name),
            partition_expression=partition_expression,
            min_column=min_column,
            max_column=max_column,
        )
        dataset["source_watermark"] = source_ts.isoformat()
        if name == "spot_candles_1m":
            dataset["cutoff"] = {
                "source_start_inclusive": source_start.isoformat(),
                "source_ts_inclusive": source_ts.isoformat(),
            }
        elif name == "spot_candles_day":
            dataset["cutoff"] = {"trade_date_exclusive": daily_cutoff.isoformat()}
        elif name == "option_stream_prior" or name == "feature_snapshots_prior":
            dataset["cutoff"] = {"source_ts_exclusive": source_ts.isoformat()}
        elif name == "daily_rv_observations":
            dataset["cutoff"] = {"trading_date_exclusive": daily_cutoff.isoformat()}
        elif name == "market_regimes":
            dataset["cutoff"] = {"trade_date_exclusive": daily_cutoff.isoformat()}
        elif name == "regime_policies":
            dataset["cutoff"] = {"created_at_inclusive": source_ts.isoformat()}
        else:
            dataset["cutoff"] = {"source_ts_inclusive": source_ts.isoformat()}
        datasets[name] = dataset

    option_iv_count = int(
        store.conn.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT ts
                FROM option_stream
                WHERE underlying = ? AND ts <= ? AND iv IS NOT NULL
                GROUP BY ts
            )
            """,
            [symbol, source_ts],
        ).fetchone()[0]
    )
    option_iv_count_exclusive = int(
        store.conn.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT ts
                FROM option_stream
                WHERE underlying = ? AND ts < ? AND iv IS NOT NULL
                GROUP BY ts
            )
            """,
            [symbol, source_ts],
        ).fetchone()[0]
    )
    option_iv_days = int(
        store.conn.execute(
            """
            SELECT COUNT(DISTINCT CAST(ts AS DATE))
            FROM option_stream
            WHERE underlying = ? AND ts <= ? AND iv IS NOT NULL
            """,
            [symbol, source_ts],
        ).fetchone()[0]
    )
    option_iv_days_exclusive = int(
        store.conn.execute(
            """
            SELECT COUNT(DISTINCT CAST(ts AS DATE))
            FROM option_stream
            WHERE underlying = ? AND ts < ? AND iv IS NOT NULL
            """,
            [symbol, source_ts],
        ).fetchone()[0]
    )
    aligned_iv_rv_count = int(
        store.conn.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT CAST(iv.ts AS DATE) AS trading_date
                FROM underlying_iv_observations AS iv
                INNER JOIN daily_rv_observations AS rv
                    ON rv.symbol = ?
                   AND rv.trading_date = CAST(iv.ts AS DATE)
                WHERE iv.underlying = ?
                  AND iv.ts <= ?
                  AND rv.trading_date < ?
                GROUP BY CAST(iv.ts AS DATE)
            )
            """,
            [symbol, symbol, source_ts, daily_cutoff],
        ).fetchone()[0]
    )

    aligned_iv_rv_count_exclusive = int(
        store.conn.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT CAST(iv.ts AS DATE) AS trading_date
                FROM underlying_iv_observations AS iv
                INNER JOIN daily_rv_observations AS rv
                    ON rv.symbol = ?
                   AND rv.trading_date = CAST(iv.ts AS DATE)
                WHERE iv.underlying = ?
                  AND iv.ts < ?
                  AND rv.trading_date < ?
                GROUP BY CAST(iv.ts AS DATE)
            )
            """,
            [symbol, symbol, source_ts, daily_cutoff],
        ).fetchone()[0]
    )

    one_minute_available_count = int(
        store.conn.execute(
            """
            SELECT COUNT(*)
            FROM spot_candles
            WHERE symbol = ? AND instrument_token = ? AND interval = '1m'
              AND ts >= ?
              AND ts + INTERVAL '1 minute' <= ?
            """,
            [symbol, spot_instrument_token, source_start, source_ts],
        ).fetchone()[0]
    )
    har_source_rows_available = int(
        store.conn.execute(
            """
            SELECT COUNT(*)
            FROM spot_candles
            WHERE symbol = ? AND instrument_token = ? AND interval = '1m'
              AND ts >= ? AND ts + INTERVAL '1 minute' <= ?
            """,
            [symbol, spot_instrument_token, source_start, session_start],
        ).fetchone()[0]
    )
    daily_available_count = int(
        store.conn.execute(
            """
            SELECT COUNT(*)
            FROM spot_candles
            WHERE symbol = ? AND instrument_token = ? AND interval = 'day'
              AND CAST(ts AT TIME ZONE 'Asia/Kolkata' AS DATE) < ?
            """,
            [symbol, spot_instrument_token, daily_cutoff],
        ).fetchone()[0]
    )

    manifest_id = uuid4().hex
    published_at = datetime.now(UTC)
    manifest = {
        "schema_version": MARKET_STATE_HISTORY_SCHEMA_VERSION,
        "manifest_id": manifest_id,
        "published_at": published_at.isoformat(),
        "source_ts": source_ts.isoformat(),
        "symbol": symbol,
        "spot_instrument_token": spot_instrument_token,
        "near_expiry": near_expiry.isoformat(),
        "history_window": {
            "har_rv_start_inclusive": source_start.isoformat(),
            "har_rv_before_exclusive": session_start.isoformat(),
            "daily_bars_before_exclusive": daily_cutoff.isoformat(),
            "daily_rv_trade_date_before_exclusive": daily_cutoff.isoformat(),
            "daily_regime_trade_date_before_exclusive": daily_cutoff.isoformat(),
            "one_minute_row_limit": _HAR_RV_SOURCE_LIMIT,
            "one_minute_plugin_history_limit": settings.evidence.plugins.multi_timeframe.history_limit,
            "daily_price_action_history_limit": _DAILY_PRICE_ACTION_LIMIT,
            "option_iv_history_limit": settings.analytics.iv_history_limit,
            "option_iv_availability_minimum": _OPTION_HISTORY_SNAPSHOT_LIMIT,
            "underlying_iv_history_limit_per_expiry": (
                settings.evidence.plugins.institutional_regime.iv_history_limit
            ),
            "underlying_iv_rows_per_expiry_including_current": (
                settings.evidence.plugins.institutional_regime.iv_history_limit + 1
            ),
        },
        "source_counts": {
            "option_iv_observations_exclusive": option_iv_count_exclusive,
            "option_iv_observations_inclusive": option_iv_count,
            "option_iv_days_exclusive": option_iv_days_exclusive,
            "option_iv_days_inclusive": option_iv_days,
            "iv_rv_aligned_observations_exclusive": aligned_iv_rv_count_exclusive,
            "iv_rv_aligned_observations_inclusive": aligned_iv_rv_count,
        },
        "history_coverage": {
            "spot_1m": {
                "requested_start_inclusive": source_start.isoformat(),
                "available_source_rows": one_minute_available_count,
                "har_source_rows_available": har_source_rows_available,
                "published_rows": datasets["spot_candles_1m"]["row_count"],
                "har_row_limit": _HAR_RV_SOURCE_LIMIT,
                "plugin_recent_row_limit": (
                    settings.evidence.plugins.multi_timeframe.history_limit
                ),
                "har_truncated": har_source_rows_available > _HAR_RV_SOURCE_LIMIT,
                "first_published_bar": datasets["spot_candles_1m"]["coverage_start"],
                "last_published_bar": datasets["spot_candles_1m"]["coverage_end"],
            },
            "spot_day": {
                "trade_date_cutoff_exclusive": daily_cutoff.isoformat(),
                "available_source_rows": daily_available_count,
                "published_rows": datasets["spot_candles_day"]["row_count"],
                "row_limit": _DAILY_PRICE_ACTION_LIMIT,
                "truncated": daily_available_count > _DAILY_PRICE_ACTION_LIMIT,
            },
            "option_iv_history": {
                "published_observations": datasets["option_iv_history"]["row_count"],
                "minimum_required": settings.analytics.min_iv_history_observations,
                "sufficient": (
                    datasets["option_iv_history"]["row_count"]
                    >= settings.analytics.min_iv_history_observations
                ),
            },
            "option_iv_availability": {
                "observations": option_iv_count,
                "minimum_required": _OPTION_HISTORY_SNAPSHOT_LIMIT,
                "sufficient": option_iv_count >= _OPTION_HISTORY_SNAPSHOT_LIMIT,
            },
            "underlying_iv_history": {
                "published_rows": datasets["underlying_iv_observations"]["row_count"],
                "prior_observations_per_expiry": (
                    settings.evidence.plugins.institutional_regime.iv_history_limit
                ),
                "current_observation_included": True,
            },
            "iv_rv_alignment": {
                "observations": aligned_iv_rv_count,
                "minimum_required": settings.analytics.min_iv_history_observations,
                "sufficient": (
                    aligned_iv_rv_count >= settings.analytics.min_iv_history_observations
                ),
            },
            "daily_rv": {
                "published_observations": datasets["daily_rv_observations"]["row_count"],
                "trade_date_cutoff_exclusive": daily_cutoff.isoformat(),
                "current_trade_date_excluded": True,
            },
            "daily_market_regime": {
                "published_observations": datasets["market_regimes"]["row_count"],
                "trade_date_cutoff_exclusive": daily_cutoff.isoformat(),
                "current_trade_date_excluded": True,
            },
            "regime_policy": {
                "published_observations": datasets["regime_policies"]["row_count"],
                "created_at_cutoff_inclusive": source_ts.isoformat(),
            },
        },
        "resampler_version": CANDLE_RESAMPLER_VERSION,
        "datasets": datasets,
        "provenance": {
            "spot_candles_1m": "kite_websocket_completed_1m_bars",
            "spot_candles_day": "kite_provider_daily_candles",
            "option_stream_prior": "kite_option_chain_capture",
            "option_iv_history": "option_stream_iv_aggregate_by_timestamp",
            "underlying_iv_observations": "persisted_underlying_iv_observations",
            "daily_rv_observations": "build_daily_rv_legacy_availability_series",
            "market_regimes": "persisted_legacy_daily_market_regime",
            "regime_policies": "persisted_canonical_regime_policy",
        },
        "decision_eligibility_asserted": False,
        "complete": True,
    }

    manifests_dir = root / "history" / "manifests"
    manifests_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = manifests_dir / f"{manifest_id}.json"
    atomic_write_json(manifest_path, manifest)
    manifest_sha256 = _sha256(manifest_path)
    pointer = {
        "schema_version": MARKET_STATE_HISTORY_SCHEMA_VERSION,
        "manifest_id": manifest_id,
        "manifest_path": _relative_path(root, manifest_path),
        "manifest_sha256": manifest_sha256,
        "source_ts": source_ts.isoformat(),
        "published_at": published_at.isoformat(),
        "complete": True,
    }
    atomic_write_json(root / "history" / "latest.json", pointer)
    return {
        "schema_version": MARKET_STATE_HISTORY_SCHEMA_VERSION,
        "manifest_id": manifest_id,
        "manifest_path": pointer["manifest_path"],
        "manifest_sha256": manifest_sha256,
        "source_ts": source_ts.isoformat(),
        "published_at": published_at.isoformat(),
        "complete": True,
    }


def read_market_state_history_manifest(
    root: Path,
    reference: dict[str, Any],
    *,
    max_age_seconds: float,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Validate the exact immutable history manifest referenced by a market snapshot."""
    import math

    if not math.isfinite(max_age_seconds) or max_age_seconds <= 0:
        raise ValueError("max_age_seconds_must_be_finite_and_positive")
    if not isinstance(reference, dict):
        raise MarketStateHistoryError("history_manifest_reference_missing")
    if reference.get("schema_version") != MARKET_STATE_HISTORY_SCHEMA_VERSION:
        raise MarketStateHistoryError("unsupported_history_reference_schema")
    if reference.get("complete") is not True:
        raise MarketStateHistoryError("history_manifest_reference_incomplete")
    manifest_path = _resolve_manifest_path(root, reference.get("manifest_path"))
    if not manifest_path.is_file():
        raise MarketStateHistoryError("history_manifest_missing")
    if _sha256(manifest_path) != reference.get("manifest_sha256"):
        raise MarketStateHistoryError("history_manifest_hash_mismatch")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise MarketStateHistoryError("history_manifest_missing") from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise MarketStateHistoryError("history_manifest_invalid") from exc
    if not isinstance(manifest, dict):
        raise MarketStateHistoryError("history_manifest_invalid")
    if manifest.get("schema_version") != MARKET_STATE_HISTORY_SCHEMA_VERSION:
        raise MarketStateHistoryError("unsupported_history_manifest_schema")
    if manifest.get("manifest_id") != reference.get("manifest_id"):
        raise MarketStateHistoryError("history_manifest_identity_mismatch")
    if manifest.get("source_ts") != reference.get("source_ts"):
        raise MarketStateHistoryError("history_manifest_source_timestamp_mismatch")
    if manifest.get("published_at") != reference.get("published_at"):
        raise MarketStateHistoryError("history_manifest_published_timestamp_mismatch")
    if manifest.get("complete") is not True or manifest.get("decision_eligibility_asserted") is not False:
        raise MarketStateHistoryError("history_manifest_not_complete_observation")

    source_ts = _utc_timestamp(manifest.get("source_ts"), "source_ts")
    published_at = _utc_timestamp(manifest.get("published_at"), "published_at")
    clock = now or datetime.now(UTC)
    if clock.tzinfo is None or clock.utcoffset() is None:
        raise ValueError("now_must_be_timezone_aware")
    clock = clock.astimezone(UTC)
    if source_ts > clock or published_at > clock:
        raise MarketStateHistoryError("future_history_manifest_timestamp")
    if (
        (clock - source_ts).total_seconds() > max_age_seconds
        or (clock - published_at).total_seconds() > max_age_seconds
    ):
        raise MarketStateHistoryError("stale_market_state_history")

    coverage = manifest.get("history_coverage")
    if not isinstance(coverage, dict):
        raise MarketStateHistoryError("history_coverage_missing")
    datasets = manifest.get("datasets")
    if not isinstance(datasets, dict):
        raise MarketStateHistoryError("history_datasets_missing")
    required = {
        "spot_candles_1m",
        "spot_candles_day",
        "option_iv_history",
        "option_stream_prior",
        "feature_snapshots_prior",
        "underlying_iv_observations",
        "daily_rv_observations",
        "spot_features",
        "market_regimes",
        "regime_policies",
    }
    if not required.issubset(datasets):
        raise MarketStateHistoryError("required_history_dataset_missing")

    for name in required:
        dataset = datasets[name]
        if not isinstance(dataset, dict) or dataset.get("complete") is not True:
            raise MarketStateHistoryError(f"history_dataset_incomplete:{name}")
        if dataset.get("source_watermark") != manifest.get("source_ts"):
            raise MarketStateHistoryError(f"history_dataset_watermark_mismatch:{name}")
        files = dataset.get("files")
        if not isinstance(files, list) or not files:
            raise MarketStateHistoryError(f"history_dataset_files_missing:{name}")
        actual_rows = 0
        for item in files:
            if not isinstance(item, dict):
                raise MarketStateHistoryError(f"invalid_history_file_metadata:{name}")
            artifact_path = _resolve_manifest_path(root, item.get("path"))
            if not artifact_path.is_file():
                raise MarketStateHistoryError(f"history_artifact_missing:{name}")
            if artifact_path.stat().st_size != item.get("size_bytes"):
                raise MarketStateHistoryError(f"history_artifact_size_mismatch:{name}")
            if _sha256(artifact_path) != item.get("sha256"):
                raise MarketStateHistoryError(f"history_artifact_hash_mismatch:{name}")
            if item.get("schema_sha256") != dataset.get("schema_sha256"):
                raise MarketStateHistoryError(f"history_artifact_schema_mismatch:{name}")
            actual_rows += int(item.get("row_count", -1))
        if actual_rows != dataset.get("row_count"):
            raise MarketStateHistoryError(f"history_dataset_row_count_mismatch:{name}")
    return manifest
