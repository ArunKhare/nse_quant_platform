"""Export diagnostic calibration inputs exclusively from governed Medallion Silver.

NIFTY candles come from unified Medallion Silver. Option IV/delta observations
come from the separately configured reference Silver database. India VIX is
an explicitly supplied and hashed NSE CSV. Legacy monolithic tables are not
read by this exporter.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb

from nse_quant.core.settings import get_settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform.medallion_regime_assembler import RegimeSourceUnavailable
from nse_quant.research.institutional_regime_price_action_v5 import DailyBar
from scripts.export_institutional_regime_calibration import (
    MINIMUM_CALIBRATION_SESSIONS,
    _load_india_vix,
    _option_features_with_diagnostics,
    _price_features,
)

IST = ZoneInfo("Asia/Kolkata")
DAILY_MINUTES = 375
DAILY_BARS_REQUIRED = 688
EXPORT_VERSION = "institutional_regime_calibration_medallion_export_v1"
CSV_COLUMNS = [
    "session", "ivp", "iv30_minus_iv90", "rr25", "adx14", "plus_di14",
    "minus_di14", "er20", "chop14", "atr14", "atr_percentile",
    "bandwidth_percentile", "range_position", "change20", "sma20_slope",
    "realized_variance", "nifty_close",
]


def _sha(value: object) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(raw).hexdigest()


def _file_sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _aware(value: Any, reason: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise RegimeSourceUnavailable(reason)
    return value.astimezone(UTC)


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--india-vix-csv", required=True, type=Path)
    parser.add_argument("--medallion-db", type=Path)
    parser.add_argument("--reference-silver-db", type=Path)
    parser.add_argument("--output", type=Path, default=Path("data/research/nifty_regime_calibration.csv"))
    parser.add_argument("--manifest", type=Path, default=Path("data/research/nifty_regime_sources.json"))
    parser.add_argument("--benchmark-output", type=Path, default=Path("data/research/nifty_benchmark_closes.csv"))
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    parser.add_argument("--iv-lookback-sessions", type=int, default=252)
    parser.add_argument("--iv-min-observations", type=int, default=30)
    return parser


def _load_governed_candles(
    conn: duckdb.DuckDBPyConnection,
    *,
    end_date: date,
    as_of: datetime,
    calendar: NSETradingCalendar,
) -> tuple[list[DailyBar], dict[date, float], dict[date, float], dict[str, Any]]:
    """Build contiguous complete daily bars and realized variance from Silver 1m revisions."""
    start_date = end_date - timedelta(days=1500)
    rows = conn.execute(
        """
        SELECT source_observation_id, revision_id, payload_hash, envelope_hash,
               candle_ts, open, high, low, close, volume, recorded_at,
               publication_asserted, decision_eligibility_asserted, instrument_token
        FROM silver.market_candles_1m
        WHERE symbol='NIFTY' AND "interval"='1m'
          AND source='kite_rest_historical' AND origin_kind='historical_import'
          AND candle_ts < ? AND recorded_at <= ? AND candle_ts >= ?
        ORDER BY candle_ts, recorded_at, revision_id
        """,
        [
            datetime.combine(end_date + timedelta(days=1), time.min, tzinfo=IST),
            as_of,
            datetime.combine(start_date, time.min, tzinfo=IST),
        ],
    ).fetchall()
    if not rows:
        raise RegimeSourceUnavailable("canonical_historical_1m_candles_unavailable")

    revisions: dict[datetime, list[tuple[Any, ...]]] = defaultdict(list)
    for row in rows:
        revisions[_aware(row[4], "daily_candle_timestamp_invalid")].append(row)

    selected: dict[datetime, tuple[Any, ...]] = {}
    for stamp, variants in revisions.items():
        if any(row[11] is not False or row[12] is not False for row in variants):
            raise RegimeSourceUnavailable("daily_candle_eligibility_flags_invalid")
        latest_recorded = max(
            _aware(row[10], "daily_candle_recorded_at_invalid") for row in variants
        )
        latest = [
            row for row in variants
            if _aware(row[10], "daily_candle_recorded_at_invalid") == latest_recorded
        ]
        if len({str(row[2]) for row in latest}) != 1:
            raise RegimeSourceUnavailable("daily_candle_same_revision_clock_conflict")
        selected[stamp] = max(latest, key=lambda row: str(row[1]))

    sessions = calendar.sessions_between(start_date, end_date)
    complete: list[tuple[DailyBar, float, str]] = []
    for session in sessions:
        open_at = datetime.combine(session.session_date, session.open_time, tzinfo=IST)
        close_at = datetime.combine(session.session_date, session.close_time, tzinfo=IST)
        expected = [
            open_at + timedelta(minutes=offset)
            for offset in range(int((close_at - open_at).total_seconds() // 60))
        ]
        if len(expected) != DAILY_MINUTES:
            continue
        candles = [selected.get(stamp.astimezone(UTC)) for stamp in expected]
        if any(row is None for row in candles):
            continue
        exact = [row for row in candles if row is not None]
        prices = [float(row[8]) for row in exact]
        ohlc = [float(value) for value in (exact[0][5], exact[-1][8])]
        highs = [float(row[6]) for row in exact]
        lows = [float(row[7]) for row in exact]
        if (
            any(not math.isfinite(value) or value <= 0 for value in prices + ohlc + highs + lows)
            or max(highs) < max(ohlc)
            or min(lows) > min(ohlc)
        ):
            raise RegimeSourceUnavailable("daily_candle_ohlc_invalid")
        rv = sum(
            math.log(current / previous) ** 2
            for previous, current in zip(prices, prices[1:])
        )
        bar = DailyBar(
            trade_date=session.session_date,
            open=float(exact[0][5]),
            high=max(highs),
            low=min(lows),
            close=prices[-1],
            volume=float(sum(int(row[9]) for row in exact)),
        )
        session_pin = _sha(
            [
                [
                    str(row[0]), str(row[1]), str(row[2]), str(row[3]),
                    row[4].isoformat(),
                    _aware(row[10], "daily_candle_recorded_at_invalid").isoformat(),
                ]
                for row in exact
            ]
        )
        complete.append((bar, rv, session_pin))

    if len(complete) < DAILY_BARS_REQUIRED or len(sessions) < DAILY_BARS_REQUIRED:
        raise RegimeSourceUnavailable("insufficient_complete_governed_daily_sessions")
    expected_dates = [item.session_date for item in sessions[-DAILY_BARS_REQUIRED:]]
    chosen = complete[-DAILY_BARS_REQUIRED:]
    if [item[0].trade_date for item in chosen] != expected_dates:
        raise RegimeSourceUnavailable("daily_candle_session_gap_in_history")

    instrument_tokens = sorted({int(row[13]) for row in rows})
    if len(instrument_tokens) != 1:
        raise RegimeSourceUnavailable("daily_candle_instrument_identity_ambiguous")
    bars = [item[0] for item in chosen]
    rv_by_session = {item[0].trade_date: item[1] for item in chosen}
    close_by_session = {item[0].trade_date: item[0].close for item in chosen}
    manifest = {
        "table": "silver.market_candles_1m",
        "source": "kite_rest_historical",
        "origin_kind": "historical_import",
        "instrument_tokens": instrument_tokens,
        "sessions": [
            {"session": item[0].trade_date.isoformat(), "revision_manifest_sha256": item[2]}
            for item in chosen
        ],
        "manifest_sha256": _sha([item[2] for item in chosen]),
        "complete_sessions": len(bars),
        "daily_minutes_required": DAILY_MINUTES,
        "realized_variance": "sum of squared consecutive within-session 1m log returns",
    }
    return bars, rv_by_session, close_by_session, manifest


def _load_governed_option_surfaces(
    conn: duckdb.DuckDBPyConnection,
    *,
    sessions: set[date],
    as_of: datetime,
) -> tuple[dict[date, dict[str, float]], dict[str, Any]]:
    """Select latest in-session Silver snapshot per date and retain exact source pins."""
    if not sessions:
        raise RegimeSourceUnavailable("no_governed_candle_sessions")
    rows = conn.execute(
        """
        SELECT ts, expiry, option_type, iv, delta, revision_id,
               bronze_snapshot_id, recorded_at, quality_status, source_ordinal
        FROM silver.option_stream_observations
        WHERE underlying='NIFTY' AND quality_status='VALID'
          AND ts <= ? AND recorded_at <= ?
          AND CAST(ts AT TIME ZONE 'Asia/Kolkata' AS DATE) BETWEEN ? AND ?
        ORDER BY ts, recorded_at, revision_id, source_ordinal
        """,
        [as_of, as_of, min(sessions), max(sessions)],
    ).fetchall()
    by_session: dict[date, list[tuple[Any, ...]]] = defaultdict(list)
    rejected: dict[str, int] = defaultdict(int)
    for row in rows:
        stamp = _aware(row[0], "option_surface_timestamp_invalid")
        local_stamp = stamp.astimezone(IST)
        session = local_stamp.date()
        if session not in sessions:
            continue
        if not time(9, 15) <= local_stamp.time().replace(tzinfo=None) <= time(15, 30):
            rejected["outside_regular_session"] += 1
            continue
        by_session[session].append(row)

    features: dict[date, dict[str, float]] = {}
    pins: dict[str, Any] = {}
    for session, candidates in by_session.items():
        latest_ts = max(_aware(row[0], "option_surface_timestamp_invalid") for row in candidates)
        latest_rows = [
            row for row in candidates
            if _aware(row[0], "option_surface_timestamp_invalid") == latest_ts
        ]
        snapshots = {row[6] for row in latest_rows}
        if len(snapshots) != 1:
            rejected["same_clock_snapshot_conflict"] += 1
            continue
        snapshot_id = next(iter(snapshots))
        revisions = {str(row[5]) for row in latest_rows}
        ordinals = [row[9] for row in latest_rows]
        if (
            not _is_sha256(snapshot_id)
            or len(revisions) != 1
            or not all(_is_sha256(value) for value in revisions)
            or len(ordinals) != len(set(ordinals))
        ):
            rejected["source_identity_invalid_or_conflicted"] += 1
            continue
        surface_rows = [(row[1], row[2], row[3], row[4]) for row in latest_rows]
        calculated, missing = _option_features_with_diagnostics(surface_rows, session=session)
        if calculated is None:
            for reason in missing:
                rejected[reason] += 1
            continue
        recorded_at = max(
            _aware(row[7], "option_surface_recorded_at_invalid") for row in latest_rows
        )
        if recorded_at < latest_ts:
            rejected["recorded_before_observation"] += 1
            continue
        features[session] = calculated
        pins[session.isoformat()] = {
            "snapshot_id": snapshot_id,
            "silver_revision_ids": sorted(revisions),
            "observed_at": latest_ts.isoformat(),
            "recorded_at_max": recorded_at.isoformat(),
            "rows": len(latest_rows),
        }

    return features, {
        "table": "silver.option_stream_observations",
        "selection": "latest in-session timestamp per IST session; one exact Bronze snapshot; no older-snapshot fallback",
        "sessions_with_snapshot": len(by_session),
        "sessions_with_complete_surface": len(features),
        "rejection_reason_counts": dict(sorted(rejected.items())),
        "session_snapshot_pins": pins,
    }


def _write_csv(path: Path, columns: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="raise")
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def export(args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    settings = get_settings()
    medallion_db = args.medallion_db or settings.medallion.root_path / "medallion.duckdb"
    reference_silver_db = (
        args.reference_silver_db
        or settings.medallion.silver.root_path / "reference_data.duckdb"
    )
    for source in (medallion_db, reference_silver_db, args.india_vix_csv):
        if not source.is_file():
            raise FileNotFoundError(source)
    if medallion_db.resolve() == reference_silver_db.resolve():
        raise ValueError("medallion_and_reference_silver_stores_must_be_separate")
    output_paths = {args.output.resolve(), args.manifest.resolve(), args.benchmark_output.resolve()}
    source_paths = {medallion_db.resolve(), reference_silver_db.resolve(), args.india_vix_csv.resolve()}
    if len(output_paths) != 3 or output_paths & source_paths:
        raise ValueError("export_output_paths_must_be_distinct_from_each_other_and_sources")

    cutoff = args.as_of or datetime.now(UTC)
    if cutoff.tzinfo is None or cutoff.utcoffset() is None:
        raise ValueError("--as-of must be timezone-aware")
    cutoff = cutoff.astimezone(UTC)
    end_date = cutoff.astimezone(IST).date() - timedelta(days=1)
    calendar = NSETradingCalendar.from_settings(settings.trading_calendar)
    valid_vix_sessions = {
        session.session_date
        for session in calendar.sessions_between(date(1990, 1, 1), end_date)
    }
    ivp, vix_summary = _load_india_vix(
        args.india_vix_csv,
        lookback_sessions=args.iv_lookback_sessions,
        minimum_observations=args.iv_min_observations,
        end_date=end_date,
        valid_sessions=valid_vix_sessions,
    )

    with duckdb.connect(str(medallion_db), read_only=True) as conn:
        bars, rv, closes, candle_manifest = _load_governed_candles(
            conn, end_date=end_date, as_of=cutoff, calendar=calendar,
        )
    price = _price_features(bars)
    with duckdb.connect(str(reference_silver_db), read_only=True) as silver_conn:
        option, option_manifest = _load_governed_option_surfaces(
            silver_conn, sessions=set(closes), as_of=cutoff,
        )

    output: list[dict[str, Any]] = []
    missing: dict[str, int] = defaultdict(int)
    for session in sorted(closes):
        values: dict[str, Any] = {
            "ivp": ivp.get(session),
            "iv30_minus_iv90": option.get(session, {}).get("iv30_minus_iv90"),
            "rr25": option.get(session, {}).get("rr25"),
            "realized_variance": rv.get(session),
            "nifty_close": closes.get(session),
        }
        values.update(price.get(session, {}))
        required = CSV_COLUMNS[1:]
        absent = [
            key for key in required
            if values.get(key) is None or not math.isfinite(float(values[key]))
        ]
        if absent:
            for key in absent:
                missing[key] += 1
            continue
        output.append(
            {"session": session.isoformat(), **{key: float(values[key]) for key in required}}
        )

    benchmark_rows: list[dict[str, str | float]] = [
        {"session": session.isoformat(), "nifty_close": close}
        for session, close in sorted(closes.items())
    ]
    _write_csv(args.output, CSV_COLUMNS, output)
    _write_csv(args.benchmark_output, ["session", "nifty_close"], benchmark_rows)
    benchmark_index = {
        date.fromisoformat(str(row["session"])): index
        for index, row in enumerate(benchmark_rows)
    }
    longest_contiguous = 0
    current_contiguous = 0
    previous_index: int | None = None
    for row in output:
        current_index = benchmark_index[date.fromisoformat(str(row["session"]))]
        if previous_index is None or current_index == previous_index + 1:
            current_contiguous += 1
        else:
            current_contiguous = 1
        longest_contiguous = max(longest_contiguous, current_contiguous)
        previous_index = current_index
    ready = longest_contiguous >= MINIMUM_CALIBRATION_SESSIONS
    manifest: dict[str, Any] = {
        "export_version": EXPORT_VERSION,
        "status": "READY_FOR_DIAGNOSTIC_CALIBRATION" if ready else "INSUFFICIENT_SOURCE_COVERAGE",
        "calibration_ready": ready,
        "mode": "diagnostic_only",
        "decision_eligibility_asserted": False,
        "paper_trading_approval_asserted": False,
        "thresholds_changed": False,
        "thresholds_promoted": False,
        "point_in_time": True,
        "no_forward_fill": True,
        "no_term_structure_extrapolation": True,
        "as_of_exclusive": cutoff.isoformat(),
        "end_date_inclusive": end_date.isoformat(),
        "minimum_complete_sessions": MINIMUM_CALIBRATION_SESSIONS,
        "complete_sessions_exported": len(output),
        "longest_contiguous_feature_sessions": longest_contiguous,
        "first_session": output[0]["session"] if output else None,
        "last_session": output[-1]["session"] if output else None,
        "missing_feature_session_counts": dict(sorted(missing.items())),
        "output_csv": {"path": str(args.output), "sha256": _file_sha(args.output), "rows": len(output)},
        "benchmark_closes_csv": {
            "path": str(args.benchmark_output),
            "sha256": _file_sha(args.benchmark_output),
            "rows": len(benchmark_rows),
        },
        "sources": {
            "medallion_db": {"path": str(medallion_db), "read_only": True, "sha256": _file_sha(medallion_db)},
            "reference_silver_db": {
                "path": str(reference_silver_db),
                "read_only": True,
                "sha256": _file_sha(reference_silver_db),
            },
            "silver_candles": candle_manifest,
            "silver_option_surface": option_manifest,
            "india_vix": vix_summary,
        },
        "feature_definitions": {
            "ivp": "point-in-time trailing percentile rank of India VIX Close",
            "iv30_minus_iv90": "30D minus 90D constant-maturity ATM IV, total-variance interpolation",
            "rr25": "30D constant-maturity call 25-delta IV minus put 25-delta IV",
            "realized_variance": "sum of squared consecutive within-session 1-minute log returns; not annualized",
            "nifty_close": "governed NIFTY Silver daily close derived from complete 1-minute session",
        },
        "governance": {
            "legacy_monolithic_database_used": False,
            "legacy_option_stream_table_used": False,
            "missing_values_imputed": False,
            "older_option_snapshot_fallback": False,
            "automatic_threshold_promotion": False,
        },
    }
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return (0 if ready else 2), manifest


def main() -> int:
    args = _parser().parse_args()
    status, manifest = export(args)
    print(f"status={manifest['status']}")
    print(f"complete_sessions={manifest['complete_sessions_exported']}")
    print(f"minimum_required_sessions={manifest['minimum_complete_sessions']}")
    print(f"csv={args.output}")
    print(f"manifest={args.manifest}")
    print(f"benchmark_closes={args.benchmark_output}")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
