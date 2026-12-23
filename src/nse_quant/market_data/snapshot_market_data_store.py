"""Read-only DuckDB query facade over an immutable Parquet history manifest."""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.core.settings import Settings, get_settings
from nse_quant.data_platform import json_codec
from nse_quant.market_data.market_state_history import (
    MarketStateHistoryError,
    read_market_state_history_manifest,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _SnapshotGeneration:
    manifest: dict[str, Any]
    source_ts: datetime
    source_counts: dict[str, Any]
    history_coverage: dict[str, Any]
    conn: duckdb.DuckDBPyConnection


def _as_json_object(value: Any) -> Any:
    if value is None or value == "":
        return {}
    if isinstance(value, (dict, list, set)):
        return value
    try:
        return json_codec.loads(value)
    except (TypeError, ValueError, json_codec.JSONDecodeError):
        return {}


def _safe_sql_string(value: str) -> str:
    return value.replace("'", "''")


def _normalize_column_type(value: str) -> str:
    normalized = value.upper().strip()
    return "VARCHAR" if normalized == "JSON" else normalized


def _normalize_utc(value: datetime) -> datetime:
    if value.tzinfo is not None and value.utcoffset() is not None:
        return value.astimezone(UTC)
    return value


def _require_aware_utc(value: object, code: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(code)
    return value.astimezone(UTC)


def _require_positive_int(value: object, code: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(code)
    return value


class SnapshotMarketDataStore:
    """Read-only store facade exposing the market-data reads used by DecisionLoop."""

    def __init__(
        self,
        *,
        root: Path,
        manifest: dict[str, Any],
        settings: Settings | None = None,
    ) -> None:
        self.root = root.resolve()
        self.manifest = manifest
        self.settings = settings or get_settings()
        self.symbol = str(manifest["symbol"])
        self.spot_instrument_token = int(manifest["spot_instrument_token"])
        self.source_ts = datetime.fromisoformat(str(manifest["source_ts"])).astimezone(UTC)
        self.history_limit = self.settings.evidence.plugins.multi_timeframe.history_limit
        self.read_only = True
        self._source_counts = manifest["source_counts"]
        self.history_coverage = manifest["history_coverage"]
        self.conn = duckdb.connect(":memory:")
        try:
            self.conn.execute("SET TimeZone = 'UTC'")
            self.conn.execute(f"SET memory_limit = '{self.settings.storage.db_memory_limit}'")
            self.conn.execute(f"SET threads = {self.settings.storage.db_threads}")
            self._create_views()
            self._validate_view_contract()
            self._lock = threading.RLock()
            self._closed = False
            self._generation = _SnapshotGeneration(
                manifest=self.manifest,
                source_ts=self.source_ts,
                source_counts=self._source_counts,
                history_coverage=self.history_coverage,
                conn=self.conn,
            )
        except Exception:
            self.conn.close()
            raise

    def _dataset_paths(self, name: str) -> list[Path]:
        dataset = self.manifest["datasets"][name]
        return [(self.root / item["path"]).resolve() for item in dataset["files"]]

    @staticmethod
    def _parquet_path_list(paths: list[Path]) -> str:
        quoted = [f"'{_safe_sql_string(str(path).replace(chr(92), '/'))}'" for path in paths]
        return "[" + ", ".join(quoted) + "]"

    def _create_view(self, name: str, paths: list[Path]) -> None:
        if not paths:
            raise MarketStateHistoryError(f"snapshot_dataset_has_no_artifact:{name}")
        path_list = self._parquet_path_list(paths)
        self.conn.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({path_list})")

    def _create_views(self) -> None:
        spot_paths = self._dataset_paths("spot_candles_1m")
        spot_paths.extend(self._dataset_paths("spot_candles_day"))
        self._create_view("spot_candles", spot_paths)
        self._create_view("feature_snapshots", self._dataset_paths("feature_snapshots_prior"))
        self._create_view("underlying_iv_observations", self._dataset_paths("underlying_iv_observations"))
        self._create_view("daily_rv_observations", self._dataset_paths("daily_rv_observations"))
        self._create_view("spot_features", self._dataset_paths("spot_features"))
        self._create_view("market_regimes", self._dataset_paths("market_regimes"))
        self._create_view("regime_policies", self._dataset_paths("regime_policies"))
        self._create_view("option_iv_history", self._dataset_paths("option_iv_history"))

    def _scalar(self, query: str) -> Any:
        row = self.conn.execute(query).fetchone()
        if row is None:
            raise MarketStateHistoryError("snapshot_scalar_query_returned_no_row")
        return row[0]

    def _validate_view_contract(self) -> None:
        schema_sources = {
            "spot_candles": "spot_candles_1m",
            "feature_snapshots": "feature_snapshots_prior",
            "option_iv_history": "option_iv_history",
            "underlying_iv_observations": "underlying_iv_observations",
            "daily_rv_observations": "daily_rv_observations",
            "spot_features": "spot_features",
            "market_regimes": "market_regimes",
            "regime_policies": "regime_policies",
        }
        for table, dataset_name in schema_sources.items():
            expected_columns = self.manifest["datasets"][dataset_name]["columns"]
            describe_rows = self.conn.execute(f"DESCRIBE {table}").fetchall()
            actual_columns = [str(row[0]) for row in describe_rows]
            actual_types = [str(row[1]) for row in describe_rows]
            expected_types = self.manifest["datasets"][dataset_name]["column_types"]
            normalized_actual_types = [_normalize_column_type(value) for value in actual_types]
            normalized_expected_types = [_normalize_column_type(value) for value in expected_types]
            if actual_columns != expected_columns or normalized_actual_types != normalized_expected_types:
                raise MarketStateHistoryError(f"snapshot_dataset_schema_mismatch:{table}")

        daily_dataset = self.manifest["datasets"]["spot_candles_day"]
        minute_dataset = self.manifest["datasets"]["spot_candles_1m"]
        if daily_dataset["columns"] != minute_dataset["columns"] or [
            _normalize_column_type(value) for value in daily_dataset["column_types"]
        ] != [_normalize_column_type(value) for value in minute_dataset["column_types"]]:
            raise MarketStateHistoryError("spot_candle_interval_schema_mismatch")

        expected_counts = {
            "spot_candles": (
                int(self.manifest["datasets"]["spot_candles_1m"]["row_count"])
                + int(self.manifest["datasets"]["spot_candles_day"]["row_count"])
            ),
            "feature_snapshots": int(self.manifest["datasets"]["feature_snapshots_prior"]["row_count"]),
            "option_iv_history": int(self.manifest["datasets"]["option_iv_history"]["row_count"]),
            "underlying_iv_observations": int(self.manifest["datasets"]["underlying_iv_observations"]["row_count"]),
            "daily_rv_observations": int(self.manifest["datasets"]["daily_rv_observations"]["row_count"]),
            "spot_features": int(self.manifest["datasets"]["spot_features"]["row_count"]),
            "market_regimes": int(self.manifest["datasets"]["market_regimes"]["row_count"]),
            "regime_policies": int(self.manifest["datasets"]["regime_policies"]["row_count"]),
        }
        for table, expected in expected_counts.items():
            actual = int(self._scalar(f"SELECT COUNT(*) FROM {table}"))
            if actual != expected:
                raise MarketStateHistoryError(f"snapshot_dataset_row_count_mismatch:{table}")

        timestamp_checks = (
            ("spot_candles", "ts", self.source_ts, True),
            ("option_iv_history", "ts", self.source_ts, True),
            ("underlying_iv_observations", "ts", self.source_ts, True),
            ("spot_features", "ts", self.source_ts, True),
            ("spot_features", "refreshed_at", self.source_ts, True),
            ("market_regimes", "ts", self.source_ts, True),
            ("feature_snapshots", "ts", self.source_ts, False),
        )
        for table, column, cutoff, inclusive in timestamp_checks:
            value = self._scalar(f"SELECT MAX({column}) FROM {table}")
            if value is not None:
                normalized_value = _normalize_utc(value)
                if normalized_value > cutoff or (not inclusive and normalized_value == cutoff):
                    raise MarketStateHistoryError(f"future_or_unbounded_snapshot_rows:{table}")

        daily_cutoff = date.fromisoformat(self.manifest["history_window"]["daily_bars_before_exclusive"])
        latest_daily_date = self._scalar(
            """
            SELECT MAX(CAST(ts AT TIME ZONE 'Asia/Kolkata' AS DATE))
            FROM spot_candles
            WHERE interval = 'day'
            """
        )
        if latest_daily_date is not None and latest_daily_date >= daily_cutoff:
            raise MarketStateHistoryError("current_day_candle_in_daily_history")

        latest_1m_bar_end = self._scalar(
            """
            SELECT MAX(ts + INTERVAL '1 minute')
            FROM spot_candles
            WHERE interval = '1m'
            """
        )
        if latest_1m_bar_end is not None and _normalize_utc(latest_1m_bar_end) > self.source_ts:
            raise MarketStateHistoryError("incomplete_or_future_1m_bar")

        latest_regime_date = self._scalar(
            """
            SELECT MAX(CAST(ts AT TIME ZONE 'Asia/Kolkata' AS DATE))
            FROM market_regimes
            """
        )
        if latest_regime_date is not None and latest_regime_date >= daily_cutoff:
            raise MarketStateHistoryError("current_or_future_daily_market_regime")

        latest_rv_date = self._scalar("SELECT MAX(trading_date) FROM daily_rv_observations")
        if latest_rv_date is not None and latest_rv_date >= daily_cutoff:
            raise MarketStateHistoryError("current_or_future_daily_rv_observation")

        latest_policy_created_at = self._scalar("SELECT MAX(created_at) FROM regime_policies")
        if latest_policy_created_at is not None and _normalize_utc(latest_policy_created_at) > self.source_ts:
            raise MarketStateHistoryError("future_regime_policy_in_snapshot")

    @property
    def lock(self) -> threading.RLock:
        """Expose re-entrant lock for external callers querying .conn directly."""
        return self._lock

    def _active_generation(self) -> _SnapshotGeneration:
        # Must be called while holding self._lock.
        if self._closed:
            raise MarketStateHistoryError("snapshot_market_data_store_closed")
        return self._generation

    def _read_cutoff(self, as_of: datetime | None, *, watermark: datetime) -> datetime:
        if as_of is None:
            return watermark
        cutoff = _require_aware_utc(as_of, "snapshot_history_as_of_must_be_timezone_aware")
        if cutoff > watermark:
            raise MarketStateHistoryError("snapshot_history_as_of_after_source_watermark")
        return cutoff

    def _as_of_count(self, key: str, as_of: datetime) -> int:
        as_of_utc = _require_aware_utc(as_of, "snapshot_count_as_of_must_be_timezone_aware")
        with self._lock:
            gen = self._active_generation()
            if as_of_utc < gen.source_ts:
                raise MarketStateHistoryError("snapshot_history_as_of_before_source_watermark")
            return int(gen.source_counts[f"{key}_inclusive"])

    def count_option_iv_observations(self, *, symbol: str, as_of: datetime) -> int:
        if symbol != self.symbol:
            return 0
        return self._as_of_count("option_iv_observations", as_of)

    def count_option_iv_days(self, *, symbol: str, as_of: datetime) -> int:
        if symbol != self.symbol:
            return 0
        return self._as_of_count("option_iv_days", as_of)

    def count_aligned_iv_rv_observations(self, *, symbol: str, as_of: datetime) -> int:
        if symbol != self.symbol:
            return 0
        return self._as_of_count("iv_rv_aligned_observations", as_of)

    def latest_iv_history(
        self,
        underlying: str,
        limit: int | None = None,
        *,
        as_of: datetime | None = None,
    ) -> list[float]:
        if underlying != self.symbol:
            return []
        max_rows = (
            self.settings.analytics.iv_history_limit
            if limit is None
            else _require_positive_int(limit, "iv_history_limit_invalid")
        )
        with self._lock:
            gen = self._active_generation()
            cutoff = self._read_cutoff(as_of, watermark=gen.source_ts)
            rows = gen.conn.execute(
                """
                SELECT atm_iv
                FROM option_iv_history
                WHERE ts <= ?
                  AND atm_iv IS NOT NULL
                ORDER BY ts DESC
                LIMIT ?
                """,
                [cutoff, max_rows],
            ).fetchall()
        return [float(row[0]) for row in reversed(rows) if row[0] is not None]

    def latest_spot_closes(
        self,
        instrument_token: int,
        interval: str = "1m",
        limit: int = 60,
        *,
        as_of: datetime | None = None,
    ) -> list[float]:
        _require_positive_int(limit, "spot_closes_limit_invalid")
        if instrument_token != self.spot_instrument_token:
            return []
        candle_cutoff = "ts + INTERVAL '1 minute' <= ?" if interval in {"1m", "minute"} else "ts <= ?"
        with self._lock:
            gen = self._active_generation()
            cutoff = self._read_cutoff(as_of, watermark=gen.source_ts)
            rows = gen.conn.execute(
                f"""
                SELECT close
                FROM spot_candles
                WHERE instrument_token = ?
                  AND interval = ?
                  AND {candle_cutoff}
                ORDER BY ts DESC
                LIMIT ?
                """,
                [instrument_token, interval, cutoff, limit],
            ).fetchall()
        return [float(row[0]) for row in reversed(rows)]

    def completed_daily_closes(
        self,
        *,
        instrument_token: int,
        before: datetime,
        limit: int,
    ) -> list[tuple[datetime, float]]:
        before_utc = _require_aware_utc(before, "daily_closes_before_must_be_timezone_aware")
        _require_positive_int(limit, "daily_closes_limit_invalid")
        with self._lock:
            gen = self._active_generation()
            rows = gen.conn.execute(
                """
                SELECT ts, close
                FROM spot_candles
                WHERE instrument_token = ?
                  AND interval = 'day'
                  AND ts < ?
                  AND isfinite(close)
                  AND close > 0
                ORDER BY ts DESC
                LIMIT ?
                """,
                [instrument_token, before_utc, limit],
            ).fetchall()
        return [(row[0], float(row[1])) for row in reversed(rows)]

    def completed_one_minute_candles(
        self,
        *,
        instrument_token: int,
        start: datetime,
        before: datetime,
        limit: int = 200000,
    ) -> list[tuple[datetime, float, float]]:
        if (
            not isinstance(start, datetime)
            or start.tzinfo is None
            or start.utcoffset() is None
            or not isinstance(before, datetime)
            or before.tzinfo is None
            or before.utcoffset() is None
            or before <= start
        ):
            raise ValueError("aware_intraday_candle_range_required")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 500000:
            raise ValueError("intraday_candle_limit_out_of_bounds")
        with self._lock:
            gen = self._active_generation()
            rows = gen.conn.execute(
                """
                SELECT ts, open, close
                FROM spot_candles
                WHERE instrument_token = ?
                  AND interval = '1m'
                  AND ts >= ?
                  AND ts + INTERVAL '1 minute' <= ?
                  AND isfinite(open) AND open > 0
                  AND isfinite(close) AND close > 0
                ORDER BY ts
                LIMIT ?
                """,
                [instrument_token, start, before, limit],
            ).fetchall()
        return [(row[0], float(row[1]), float(row[2])) for row in rows]

    def get_market_regime_as_of(
        self,
        symbol: str,
        ts: datetime,
    ) -> dict[str, Any] | None:
        with self._lock:
            gen = self._active_generation()
            row = gen.conn.execute(
                """
                SELECT trend_regime, volatility_regime, iv_regime, regime,
                       features, regime_vocabulary
                FROM market_regimes
                WHERE symbol = ?
                  AND ts <= ?
                  AND regime_vocabulary = 'legacy_daily_v0'
                ORDER BY ts DESC
                LIMIT 1
                """,
                [symbol, ts],
            ).fetchone()
        if row is None:
            return None
        return {
            "trend_regime": row[0],
            "volatility_regime": row[1],
            "iv_regime": row[2],
            "regime": row[3],
            "features": _as_json_object(row[4]),
            "regime_vocabulary": row[5],
        }

    def latest_regime_policy(
        self,
        symbol: str,
        as_of: datetime,
    ) -> dict[str, Any] | None:
        as_of_date = as_of.date() if isinstance(as_of, datetime) else as_of
        with self._lock:
            gen = self._active_generation()
            row = gen.conn.execute(
                """
                SELECT policy_id, allowed_regimes, selection_status, test_end,
                       risk_limits, regime_metrics, regime_vocabulary
                FROM regime_policies
                WHERE symbol = ?
                  AND regime_vocabulary = 'canonical_v1'
                  AND test_start <= ?
                  AND test_end >= ?
                ORDER BY test_start DESC
                LIMIT 1
                """,
                [symbol, as_of_date, as_of_date],
            ).fetchone()
            if row is not None:
                status = row[2]
            else:
                row = gen.conn.execute(
                    """
                    SELECT policy_id, allowed_regimes, selection_status, test_end,
                           risk_limits, regime_metrics, regime_vocabulary
                    FROM regime_policies
                    WHERE symbol = ?
                      AND regime_vocabulary = 'canonical_v1'
                      AND test_end < ?
                    ORDER BY test_end DESC
                    LIMIT 1
                    """,
                    [symbol, as_of_date],
                ).fetchone()
                if row is None:
                    return None
                status = "STALE"

        allowed_regimes = _as_json_object(row[1])
        risk_limits = _as_json_object(row[4])
        regime_metrics = _as_json_object(row[5])
        return {
            "policy_id": row[0],
            "allowed_regimes": set(allowed_regimes if isinstance(allowed_regimes, list) else []),
            "selection_status": status,
            "test_end": row[3],
            "risk_limits": risk_limits if isinstance(risk_limits, dict) else {},
            "regime_metrics": regime_metrics if isinstance(regime_metrics, dict) else {},
            "regime_vocabulary": row[6],
        }

    def refresh_from_snapshot(
        self,
        snapshot: dict[str, Any],
        *,
        max_age_seconds: float,
        now: datetime | None = None,
    ) -> None:
        """Atomically swap this facade's immutable snapshot generation under lock."""
        with self._lock:
            self._active_generation()

        candidate = open_market_state_snapshot_store(
            self.root,
            snapshot,
            max_age_seconds=max_age_seconds,
            now=now,
            settings=self.settings,
        )
        previous_connection: duckdb.DuckDBPyConnection | None = None
        try:
            with self._lock:
                current = self._active_generation()
                if candidate.symbol != self.symbol:
                    raise MarketStateHistoryError("snapshot_market_data_symbol_changed")
                if candidate.spot_instrument_token != self.spot_instrument_token:
                    raise MarketStateHistoryError("snapshot_market_data_instrument_changed")
                if candidate.source_ts < current.source_ts:
                    raise MarketStateHistoryError("snapshot_market_data_watermark_regressed")

                previous_connection = current.conn
                next_gen = _SnapshotGeneration(
                    manifest=candidate.manifest,
                    source_ts=candidate.source_ts,
                    source_counts=candidate._source_counts,
                    history_coverage=candidate.history_coverage,
                    conn=candidate.conn,
                )
                self._generation = next_gen
                self.manifest = next_gen.manifest
                self.source_ts = next_gen.source_ts
                self._source_counts = next_gen.source_counts
                self.history_coverage = next_gen.history_coverage
                self.conn = next_gen.conn
                old_ts = current.source_ts
            logger.info(
                "Refreshed market-state snapshot store symbol=%s old_source_ts=%s new_source_ts=%s",
                self.symbol,
                old_ts.isoformat(),
                next_gen.source_ts.isoformat(),
            )
        except BaseException:
            candidate.close()
            raise
        else:
            if previous_connection is not None:
                with self._lock:
                    previous_connection.close()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._generation.conn.close()

    def write_option_stream(self, *_args: Any, **_kwargs: Any) -> int:
        raise RuntimeError("immutable_market_state_snapshot_is_read_only")

    def __enter__(self) -> SnapshotMarketDataStore:
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()


def open_market_state_snapshot_store(
    root: Path,
    snapshot: dict[str, Any],
    *,
    max_age_seconds: float,
    now: datetime | None = None,
    settings: Settings | None = None,
) -> SnapshotMarketDataStore:
    """Open the exact validated history manifest referenced by a market-state JSON snapshot."""
    if snapshot.get("complete") is not True:
        raise MarketStateHistoryError("capture_observation_snapshot_incomplete")
    if snapshot.get("artifact_scope") != "live_capture_observation":
        raise MarketStateHistoryError("unsupported_market_state_artifact_scope")
    if snapshot.get("decision_eligibility_asserted") is not False:
        raise MarketStateHistoryError("decision_eligibility_must_remain_false")
    reference = snapshot.get("history_manifest")
    manifest = read_market_state_history_manifest(
        root,
        reference,
        max_age_seconds=max_age_seconds,
        now=now,
    )
    if manifest.get("source_ts") != snapshot.get("source_ts"):
        raise MarketStateHistoryError("snapshot_history_source_timestamp_mismatch")
    capture = snapshot.get("capture")
    if not isinstance(capture, dict):
        raise MarketStateHistoryError("snapshot_capture_metadata_missing")
    if manifest.get("symbol") != capture.get("symbol"):
        raise MarketStateHistoryError("snapshot_history_symbol_mismatch")
    if int(manifest.get("spot_instrument_token", -1)) != int(capture.get("spot_instrument_token", -2)):
        raise MarketStateHistoryError("snapshot_history_instrument_mismatch")
    return SnapshotMarketDataStore(root=root, manifest=manifest, settings=settings)
