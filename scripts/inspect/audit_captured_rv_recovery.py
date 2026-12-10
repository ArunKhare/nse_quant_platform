from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd

from nse_quant.persistence.store_paths import market_data_store_path


REQUIRED_CLOSES = 50
QUERY_LIMIT = max(REQUIRED_CLOSES + 1, 16 * 60 + 1)
ANNUALIZATION_FACTOR = math.sqrt(252 * 375)
FLOAT_COLUMNS = ("open", "high", "low", "close")
INTEGER_COLUMNS = ("volume", "oi")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_path(root: Path, value: str) -> Path:
    path = Path(value)
    return path.resolve() if path.is_absolute() else (root / path).resolve()


def manifest_reference(snapshot: dict[str, Any]) -> tuple[Path, dict[str, Any]]:
    reference = snapshot.get("history_manifest")
    if not isinstance(reference, dict):
        raise ValueError("history_manifest_missing")

    relative = (
        reference.get("manifest_path")
        or reference.get("path")
        or reference.get("relative_path")
    )
    if not relative:
        raise ValueError("history_manifest_path_missing")

    return Path(str(relative)), reference


def load_manifest(root: Path, snapshot: dict[str, Any]) -> dict[str, Any]:
    relative, reference = manifest_reference(snapshot)
    path = resolve_path(root, str(relative))
    expected = reference.get("sha256") or reference.get("manifest_sha256")

    if not expected:
        raise ValueError("manifest_sha256_missing")
    if not path.is_file():
        raise FileNotFoundError(f"manifest_missing:{path}")

    actual = sha256_file(path)
    if actual.lower() != str(expected).lower():
        raise ValueError("manifest_sha256_mismatch")

    return json.loads(path.read_text(encoding="utf-8"))


def load_manifest_candles(
    root: Path,
    manifest: dict[str, Any],
) -> pd.DataFrame:
    dataset = (manifest.get("datasets") or {}).get("spot_candles_1m")
    if not isinstance(dataset, dict):
        raise ValueError("spot_candles_1m_dataset_missing")

    files = dataset.get("files") or []
    if not files:
        raise ValueError("spot_candles_1m_files_missing")

    frames: list[pd.DataFrame] = []
    for metadata in files:
        relative = metadata.get("path") or metadata.get("relative_path")
        if not relative:
            raise ValueError("parquet_path_missing")

        path = resolve_path(root, str(relative))
        expected = metadata.get("sha256") or metadata.get("file_sha256")
        if not expected:
            raise ValueError(f"parquet_sha256_missing:{relative}")
        if not path.is_file():
            raise FileNotFoundError(f"parquet_missing:{path}")
        if sha256_file(path).lower() != str(expected).lower():
            raise ValueError(f"parquet_sha256_mismatch:{relative}")

        frames.append(pd.read_parquet(path))

    candles = pd.concat(frames, ignore_index=True)
    required = {"symbol", "interval", "ts", "close", "instrument_token"}
    missing = required.difference(candles.columns)
    if missing:
        raise ValueError(f"manifest_candle_columns_missing:{sorted(missing)}")

    candles["ts"] = pd.to_datetime(candles["ts"], utc=True, errors="coerce")
    candles = candles.dropna(subset=["ts"])
    return candles


def close_equal(left: Any, right: Any) -> bool:
    try:
        return bool(np.isclose(float(left), float(right), rtol=1e-12, atol=1e-10))
    except (TypeError, ValueError):
        return left == right


def compare_manifest_overlap(
    manifest_candles: pd.DataFrame,
    database_candles: pd.DataFrame,
    *,
    symbol: str,
    instrument_token: int,
) -> tuple[int, int]:
    source = manifest_candles[
        (manifest_candles["symbol"].astype(str) == symbol)
        & (manifest_candles["interval"].astype(str) == "1m")
        & (
            pd.to_numeric(manifest_candles["instrument_token"], errors="coerce")
            == instrument_token
        )
    ].copy()

    if source.empty or database_candles.empty:
        return 0, 0

    source = source.drop_duplicates("ts", keep="last").set_index("ts")
    database = database_candles.drop_duplicates("ts", keep="last").set_index("ts")
    shared = source.index.intersection(database.index)

    mismatches = 0
    for timestamp in shared:
        left = source.loc[timestamp]
        right = database.loc[timestamp]

        for column in FLOAT_COLUMNS:
            if column in source.columns and column in database.columns:
                if not close_equal(left[column], right[column]):
                    mismatches += 1
                    break
        else:
            for column in INTEGER_COLUMNS:
                if column in source.columns and column in database.columns:
                    left_value = left[column]
                    right_value = right[column]
                    if pd.isna(left_value) and pd.isna(right_value):
                        continue
                    if pd.isna(left_value) or pd.isna(right_value):
                        mismatches += 1
                        break
                    if int(left_value) != int(right_value):
                        mismatches += 1
                        break

    return len(shared), mismatches


def replay_database_window(
    connection: duckdb.DuckDBPyConnection,
    *,
    symbol: str,
    instrument_token: int,
    as_of: pd.Timestamp,
) -> pd.DataFrame:
    rows = connection.execute(
        """
        SELECT ts, open, high, low, close, volume, oi
        FROM spot_candles
        WHERE symbol = ?
          AND instrument_token = ?
          AND interval = '1m'
          AND ts + INTERVAL '1 minute' <= ?
        ORDER BY ts DESC
        LIMIT ?
        """,
        [symbol, instrument_token, as_of.to_pydatetime(), QUERY_LIMIT],
    ).fetchdf()

    if rows.empty:
        return rows

    rows["ts"] = pd.to_datetime(rows["ts"], utc=True, errors="coerce")
    return rows.dropna(subset=["ts"]).sort_values("ts").reset_index(drop=True)


def replay_rv(candles: pd.DataFrame) -> tuple[float | None, int, int]:
    # Production selects at most 51 closes, but does NOT require 51.
    # It calculates RV whenever at least two returns can be formed.
    feature_rows = candles.tail(REQUIRED_CLOSES + 1)
    closes = [float(value) for value in feature_rows["close"].tolist()]
    close_count = len(closes)

    returns = [
        (closes[index] / closes[index - 1]) - 1
        for index in range(1, len(closes))
        if closes[index - 1]
    ]
    return_count = len(returns)

    if return_count < 2:
        return None, close_count, return_count

    mean_return = sum(returns) / len(returns)
    variance = sum(
        (value - mean_return) ** 2 for value in returns
    ) / (len(returns) - 1)
    replayed_rv = math.sqrt(variance) * ANNUALIZATION_FACTOR

    return replayed_rv, close_count, return_count


def read_snapshot(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def audit_one(
    snapshot_path: Path,
    root: Path,
    connection: duckdb.DuckDBPyConnection,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "snapshot_id": snapshot_path.stem,
        "status": "ERROR",
        "underlying": None,
        "instrument_token": None,
        "captured_rv": None,
        "database_replayed_rv": None,
        "absolute_difference": None,
        "database_close_count": 0,
        "database_return_count": 0,
        "manifest_overlap_count": 0,
        "manifest_overlap_mismatch_count": 0,
        "feature_ts": None,
        "refresh_as_of": None,
        "database_last_candle_ts": None,
        "captured_close": None,
        "database_last_close": None,
        "latest_close_matches": None,
        "error": None,
    }

    try:
        snapshot = read_snapshot(snapshot_path)
        option_features = snapshot.get("option_features") or {}
        feature_id = option_features.get("feature_id")
        spot = snapshot.get("spot") or {}
        feature = spot.get("latest_feature") or {}

        symbol = feature.get("symbol")
        if not symbol and feature_id:
            symbol = str(feature_id).split(":", 1)[0]
        if not symbol:
            result["status"] = "NO_UNDERLYING"
            return result

        captured_rv = feature.get("rv_1m_30")
        if captured_rv is None:
            result["status"] = "NO_CAPTURED_RV"
            return result

        captured_rv = float(captured_rv)
        result["underlying"] = str(symbol)
        result["captured_rv"] = captured_rv

        capture = snapshot.get("capture") or {}
        token = capture.get("token")

        # Some historical snapshots omit capture.token even though the
        # immutable candle manifest carries instrument_token. Resolve only
        # when exactly one token exists for this underlying in the manifest.
        manifest = load_manifest(root, snapshot)
        manifest_candles = load_manifest_candles(root, manifest)

        if token is None:
            candidates = (
                manifest_candles.loc[
                    (manifest_candles["symbol"].astype(str) == str(symbol))
                    & (manifest_candles["interval"].astype(str) == "1m"),
                    "instrument_token",
                ]
                .dropna()
                .astype("int64")
                .unique()
                .tolist()
            )
            result["manifest_instrument_token_candidates"] = len(candidates)
            if len(candidates) != 1:
                result["status"] = "INSTRUMENT_TOKEN_UNRESOLVED"
                return result
            token = candidates[0]
            result["instrument_token_source"] = "unique_manifest_candidate"
        else:
            token = int(token)
            result["instrument_token_source"] = "snapshot_capture_token"

        token = int(token)
        result["instrument_token"] = token

        refresh_value = feature.get("refreshed_at")
        if not refresh_value:
            result["status"] = "REFRESH_TIMESTAMP_MISSING"
            return result

        refresh_as_of = pd.to_datetime(refresh_value, utc=True)
        feature_ts = pd.to_datetime(feature.get("ts"), utc=True)
        result["refresh_as_of"] = refresh_as_of.isoformat()
        result["feature_ts"] = feature_ts.isoformat()

        captured_close = feature.get("close")
        if captured_close is not None:
            result["captured_close"] = float(captured_close)

        database_candles = replay_database_window(
            connection,
            symbol=str(symbol),
            instrument_token=token,
            as_of=refresh_as_of,
        )

        # The production method retains at most the latest 51 rows for the
        # feature calculation. Compare that exact input window with the
        # immutable snapshot artifact, not the full database lookback query.
        database_input = database_candles.tail(REQUIRED_CLOSES + 1).copy()
        overlap_count, overlap_mismatches = compare_manifest_overlap(
            manifest_candles,
            database_input,
            symbol=str(symbol),
            instrument_token=token,
        )
        result["manifest_overlap_count"] = overlap_count
        result["manifest_overlap_mismatch_count"] = overlap_mismatches

        if not database_candles.empty:
            latest = database_candles.iloc[-1]
            result["database_last_candle_ts"] = latest["ts"].isoformat()
            result["database_last_close"] = float(latest["close"])

            if captured_close is not None:
                result["latest_close_matches"] = close_equal(
                    captured_close,
                    latest["close"],
                )

        value, close_count, return_count = replay_rv(database_input)
        result["database_close_count"] = close_count
        result["database_return_count"] = return_count

        if value is None:
            result["status"] = "STILL_INSUFFICIENT"
            return result

        difference = abs(captured_rv - value)
        result["database_replayed_rv"] = value
        result["absolute_difference"] = difference

        parity = bool(np.isclose(captured_rv, value, rtol=1e-10, atol=1e-12))

        latest_timestamp_matches = (
            not database_input.empty
            and database_input.iloc[-1]["ts"] == feature_ts
        )
        result["latest_timestamp_matches"] = bool(latest_timestamp_matches)

        if overlap_mismatches:
            result["status"] = "DB_OVERLAP_MISMATCH"
        elif not latest_timestamp_matches or not result["latest_close_matches"]:
            result["status"] = "LATEST_CANDLE_MISMATCH"
        elif parity and overlap_count == len(database_input):
            result["status"] = "REPLAY_MATCH_FULL_INPUT_VERIFIED"
        elif parity and overlap_count > 0:
            result["status"] = "REPLAY_MATCH_PARTIAL_INPUT_OVERLAP"
        elif parity:
            result["status"] = "REPLAY_MATCH_NO_INPUT_OVERLAP"
        elif overlap_count == len(database_input):
            result["status"] = "REPLAY_MISMATCH_FULL_INPUT_VERIFIED"
        elif overlap_count > 0:
            result["status"] = "REPLAY_MISMATCH_PARTIAL_INPUT_OVERLAP"
        else:
            result["status"] = "REPLAY_MISMATCH_NO_INPUT_OVERLAP"

        return result

    except Exception as exc:
        result["status"] = "ERROR"
        result["error"] = f"{type(exc).__name__}: {exc}"
        return result


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Recover captured-RV replay windows from the read-only "
            "operational market_data DuckDB."
        )
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path("data/market_state"),
        help="Market-state artifact root.",
    )
    parser.add_argument(
        "--audit-csv",
        type=Path,
        default=Path("reports/captured-rv-replay-audit.csv"),
        help="Initial captured-RV audit CSV; only INSUFFICIENT rows are processed.",
    )
    parser.add_argument(
        "--market-data-db",
        type=Path,
        default=None,
        help="Optional explicit market_data.duckdb path.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("reports/captured-rv-recovery-audit.csv"),
        help="Recovery audit CSV output.",
    )
    args = parser.parse_args()

    root = args.root.resolve()
    audit_csv = args.audit_csv.resolve()
    output = args.output.resolve()

    if not audit_csv.is_file():
        raise SystemExit(f"Initial audit CSV not found: {audit_csv}")

    database_path = (
        args.market_data_db.resolve()
        if args.market_data_db
        else market_data_store_path().resolve()
    )

    if not database_path.is_file():
        raise SystemExit(
            "Operational market-data database not found: "
            f"{database_path}. Check TRADING_DATA_ROOT or pass --market-data-db."
        )

    with audit_csv.open("r", encoding="utf-8-sig", newline="") as handle:
        audit_rows = list(csv.DictReader(handle))

    insufficient_rows = [
        row for row in audit_rows
        if row.get("status") == "INSUFFICIENT"
    ]

    if not insufficient_rows:
        raise SystemExit("No INSUFFICIENT snapshots found in the initial audit CSV.")

    print(f"Market-data database: {database_path}")
    print(f"Snapshots to recover: {len(insufficient_rows)}")
    print("Database access     : read-only")
    print("Replay contract     : up to 51 completed closes; minimum 3 closes / 2 returns")
    print()

    # Do not create or migrate any tables. This connection is read-only.
    connection = duckdb.connect(str(database_path), read_only=True)

    results: list[dict[str, Any]] = []
    try:
        for index, row in enumerate(insufficient_rows, start=1):
            snapshot_name = row.get("snapshot_file") or (
                f"{row.get('snapshot_id')}.json"
            )
            snapshot_path = root / "snapshots" / snapshot_name

            if not snapshot_path.is_file():
                results.append({
                    "snapshot_id": row.get("snapshot_id"),
                    "status": "SNAPSHOT_FILE_MISSING",
                    "error": str(snapshot_path),
                })
                continue

            results.append(audit_one(snapshot_path, root, connection))

            if index % 25 == 0 or index == len(insufficient_rows):
                print(f"Processed {index}/{len(insufficient_rows)}")

    finally:
        connection.close()

    counts = pd.Series(
        [row.get("status", "ERROR") for row in results]
    ).value_counts()

    output.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(results).to_csv(output, index=False)

    print("\n========== CAPTURED RV RECOVERY ==========")
    for status, count in counts.items():
        print(f"{status:40s}: {count}")

    recovered = int(counts.get("REPLAY_MATCH_FULL_INPUT_VERIFIED", 0))
    partial = int(counts.get("REPLAY_MATCH_PARTIAL_INPUT_OVERLAP", 0))
    print("------------------------------------------")
    print(f"Previously insufficient       : {len(insufficient_rows)}")
    print(f"Full input replay + parity    : {recovered}")
    print(f"Partial overlap replay + parity: {partial}")
    print(f"No-overlap replay matches     : {int(counts.get('REPLAY_MATCH_NO_INPUT_OVERLAP', 0))}")
    print(f"Still insufficient            : {int(counts.get('STILL_INSUFFICIENT', 0))}")
    print(f"Output                  : {output}")

    errors = int(counts.get("ERROR", 0))
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
