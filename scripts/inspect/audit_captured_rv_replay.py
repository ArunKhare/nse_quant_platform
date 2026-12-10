from __future__ import annotations

import argparse
import hashlib
import json
import math
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

RTOL = 1e-10
ATOL = 1e-12

REQUIRED_CLOSES = 50
REQUIRED_RETURN_COUNT = REQUIRED_CLOSES

ANNUALIZATION_FACTOR = math.sqrt(252 * 375)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()

    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def resolve_path(root: Path, relative_path: str) -> Path:
    path = Path(relative_path)

    if not path.is_absolute():
        path = root / path

    return path.resolve()


def get_manifest_path(reference: dict[str, Any]) -> str:
    value = reference.get("manifest_path") or reference.get("path") or reference.get("relative_path")

    if not value:
        raise ValueError("history_manifest_path_missing")

    return str(value)


def get_expected_hash(metadata: dict[str, Any]) -> str | None:
    for key in (
        "sha256",
        "file_sha256",
        "content_sha256",
        "manifest_sha256",
    ):
        value = metadata.get(key)

        if value:
            return str(value).lower()

    return None


def verify_hash(path: Path, metadata: dict[str, Any]) -> tuple[bool, str]:
    expected = get_expected_hash(metadata)

    if not expected:
        return False, "expected_sha256_missing"

    if not path.is_file():
        return False, "file_missing"

    actual = sha256_file(path)

    if actual.lower() != expected:
        return False, f"sha256_mismatch:expected={expected}:actual={actual}"

    return True, actual


class ParquetCache:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.frames: dict[str, pd.DataFrame] = {}
        self.hash_results: dict[str, tuple[bool, str]] = {}

    def load(
        self,
        metadata: dict[str, Any],
    ) -> tuple[pd.DataFrame, str]:
        relative_path = metadata.get("path") or metadata.get("relative_path")

        if not relative_path:
            raise ValueError("parquet_relative_path_missing")

        path = resolve_path(self.root, str(relative_path))
        cache_key = str(path)

        if cache_key not in self.hash_results:
            self.hash_results[cache_key] = verify_hash(path, metadata)

        valid, hash_result = self.hash_results[cache_key]

        if not valid:
            raise ValueError(f"parquet_hash_verification_failed:{relative_path}:{hash_result}")

        if cache_key not in self.frames:
            self.frames[cache_key] = pd.read_parquet(path)

        return self.frames[cache_key], hash_result


def load_manifest(
    root: Path,
    snapshot: dict[str, Any],
) -> tuple[dict[str, Any], str]:
    reference = snapshot.get("history_manifest")

    if not isinstance(reference, dict):
        raise ValueError("history_manifest_missing")

    relative_path = get_manifest_path(reference)
    manifest_path = resolve_path(root, relative_path)

    valid, result = verify_hash(manifest_path, reference)

    if not valid:
        raise ValueError(f"manifest_hash_verification_failed:{result}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    return manifest, result


def load_spot_candles(
    manifest: dict[str, Any],
    cache: ParquetCache,
) -> tuple[pd.DataFrame, int]:
    datasets = manifest.get("datasets") or {}
    dataset = datasets.get("spot_candles_1m")

    if not isinstance(dataset, dict):
        raise ValueError("spot_candles_1m_dataset_missing")

    files = dataset.get("files") or []

    if not files:
        raise ValueError("spot_candles_1m_files_missing")

    frames: list[pd.DataFrame] = []

    for metadata in files:
        frame, _ = cache.load(metadata)
        frames.append(frame.copy())

    candles = pd.concat(frames, ignore_index=True)

    required_columns = {
        "symbol",
        "interval",
        "ts",
        "close",
    }

    missing = required_columns.difference(candles.columns)

    if missing:
        raise ValueError(f"spot_candles_missing_columns:{sorted(missing)}")

    candles["ts"] = pd.to_datetime(
        candles["ts"],
        utc=True,
        errors="coerce",
    )

    candles["close"] = pd.to_numeric(
        candles["close"],
        errors="coerce",
    )

    candles = candles.dropna(subset=["ts", "close"])

    candles = candles[np.isfinite(candles["close"]) & (candles["close"] > 0)]

    return candles, len(files)


def get_snapshot_feature(
    snapshot: dict[str, Any],
) -> tuple[str | None, dict[str, Any]]:
    spot = snapshot.get("spot") or {}
    feature = spot.get("latest_feature") or {}

    if not isinstance(feature, dict):
        feature = {}

    symbol = feature.get("symbol")

    if not symbol:
        option_features = snapshot.get("option_features") or {}
        feature_id = option_features.get("feature_id")

        if feature_id:
            symbol = str(feature_id).split(":", 1)[0]

    return (
        str(symbol) if symbol else None,
        feature,
    )


def replay_active_refresh(
    eligible: pd.DataFrame,
) -> tuple[float | None, int, int]:
    """
    Reproduce the active spot-feature refresh.

    Uses 51 closes, 50 simple percentage returns,
    sample standard deviation and sqrt(252 * 375).
    """
    active_closes = eligible.tail(REQUIRED_CLOSES + 1)["close"].astype(float)

    close_count = len(active_closes)

    # Calculate available returns even when history is insufficient.
    returns = active_closes.pct_change().dropna()
    return_count = len(returns)

    if close_count < REQUIRED_CLOSES + 1:
        return None, close_count, return_count

    if return_count != REQUIRED_RETURN_COUNT:
        return None, close_count, return_count

    replayed_rv = float(returns.std(ddof=1) * ANNUALIZATION_FACTOR)

    return replayed_rv, close_count, return_count


def audit_snapshot(
    snapshot_path: Path,
    root: Path,
    cache: ParquetCache,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "snapshot_file": snapshot_path.name,
        "snapshot_id": snapshot_path.stem,
        "status": "ERROR",
        "underlying": None,
        "captured_rv_1m_30": None,
        "replayed_rv": None,
        "absolute_difference": None,
        "close_count": 0,
        "return_count": 0,
        "candle_file_count": 0,
        "feature_ts": None,
        "last_candle_ts": None,
        "captured_close": None,
        "last_candle_close": None,
        "close_matches": None,
        "manifest_hash_verified": False,
        "error": None,
    }

    try:
        snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))

        underlying, feature = get_snapshot_feature(snapshot)

        result["underlying"] = underlying

        if not underlying:
            result["status"] = "NO_UNDERLYING"
            return result

        captured_rv = feature.get("rv_1m_30")

        if captured_rv is None:
            result["status"] = "NO_CAPTURED_RV"
            return result

        captured_rv = float(captured_rv)

        if not math.isfinite(captured_rv):
            result["status"] = "INVALID_CAPTURED_RV"
            return result

        result["captured_rv_1m_30"] = captured_rv

        feature_ts_value = feature.get("ts")

        if not feature_ts_value:
            result["status"] = "FEATURE_TIMESTAMP_MISSING"
            return result

        feature_ts = pd.to_datetime(
            feature_ts_value,
            utc=True,
        )

        result["feature_ts"] = feature_ts.isoformat()

        captured_close = feature.get("close")

        if captured_close is not None:
            result["captured_close"] = float(captured_close)

        manifest, manifest_hash = load_manifest(
            root,
            snapshot,
        )

        result["manifest_hash_verified"] = True

        candles, file_count = load_spot_candles(
            manifest,
            cache,
        )

        result["candle_file_count"] = file_count

        # Match the active refresh query:
        # symbol + instrument_token + 1m + completed candle cutoff.
        eligible = candles[
            (candles["symbol"].astype(str) == underlying)
            & (candles["interval"].astype(str) == "1m")
            & (candles["ts"] <= feature_ts)
        ].copy()

        capture = snapshot.get("capture") or {}
        instrument_token = capture.get("token")

        if instrument_token is not None and "instrument_token" in eligible.columns:
            eligible = eligible[
                pd.to_numeric(
                    eligible["instrument_token"],
                    errors="coerce",
                )
                == int(instrument_token)
            ]

        eligible = eligible.sort_values("ts").drop_duplicates("ts", keep="last").reset_index(drop=True)

        if not eligible.empty:
            last = eligible.iloc[-1]

            result["last_candle_ts"] = last["ts"].isoformat()
            result["last_candle_close"] = float(last["close"])

            if captured_close is not None:
                result["close_matches"] = bool(
                    np.isclose(
                        float(captured_close),
                        float(last["close"]),
                        rtol=RTOL,
                        atol=ATOL,
                    )
                )

        replayed_rv, close_count, return_count = replay_active_refresh(eligible)

        result["close_count"] = close_count
        result["return_count"] = return_count

        if replayed_rv is None:
            result["status"] = "INSUFFICIENT"
            return result

        difference = abs(captured_rv - replayed_rv)

        result["replayed_rv"] = replayed_rv
        result["absolute_difference"] = difference

        result["status"] = (
            "MATCH"
            if np.isclose(
                captured_rv,
                replayed_rv,
                rtol=RTOL,
                atol=ATOL,
            )
            else "RV_MISMATCH"
        )

        return result

    except Exception as exc:
        result["status"] = "ERROR"
        result["error"] = f"{type(exc).__name__}: {exc}"
        return result


def main() -> int:
    parser = argparse.ArgumentParser(
        description=("Audit captured RV against the active DuckDBStore spot-feature refresh implementation.")
    )

    parser.add_argument(
        "--root",
        type=Path,
        default=Path("data/market_state"),
        help="Market-state artifact root.",
    )

    parser.add_argument(
        "--snapshots",
        type=Path,
        default=None,
        help="Snapshot directory. Defaults to ROOT/snapshots.",
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=Path("reports/captured-rv-replay-audit.csv"),
        help="CSV report output path.",
    )

    args = parser.parse_args()

    root = args.root.resolve()

    snapshot_dir = args.snapshots.resolve() if args.snapshots else root / "snapshots"

    if not root.is_dir():
        raise SystemExit(f"Market-state root not found: {root}")

    if not snapshot_dir.is_dir():
        raise SystemExit(f"Snapshot directory not found: {snapshot_dir}")

    snapshot_files = sorted(snapshot_dir.glob("*.json"))

    if not snapshot_files:
        raise SystemExit(f"No snapshot JSON files found: {snapshot_dir}")

    print(f"Market-state root : {root}")
    print(f"Snapshot directory: {snapshot_dir}")
    print(f"Snapshots found   : {len(snapshot_files)}")
    print("Replay method     : 51 closes / 50 simple returns")
    print("Annualization     : sqrt(252 * 375)")
    print()

    cache = ParquetCache(root)

    results: list[dict[str, Any]] = []

    for index, snapshot_path in enumerate(snapshot_files, start=1):
        result = audit_snapshot(
            snapshot_path,
            root,
            cache,
        )

        results.append(result)

        if index % 25 == 0 or index == len(snapshot_files):
            print(f"Processed {index}/{len(snapshot_files)}")

    counts = Counter(result["status"] for result in results)

    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)

    report = pd.DataFrame(results)

    report.to_csv(
        output,
        index=False,
    )

    print("\n========== CAPTURED RV REPLAY AUDIT ==========")

    for status in (
        "MATCH",
        "RV_MISMATCH",
        "INSUFFICIENT",
        "NO_CAPTURED_RV",
        "INVALID_CAPTURED_RV",
        "NO_UNDERLYING",
        "FEATURE_TIMESTAMP_MISSING",
        "ERROR",
    ):
        print(f"{status:28s}: {counts.get(status, 0)}")

    total = len(results)
    match_count = counts.get("MATCH", 0)
    mismatch_count = counts.get("RV_MISMATCH", 0)
    insufficient_count = counts.get("INSUFFICIENT", 0)

    comparable = match_count + mismatch_count

    parity_rate = match_count / comparable * 100 if comparable else 0.0

    print("----------------------------------------------")
    print(f"Total snapshots             : {total}")
    print(f"Comparable snapshots        : {comparable}")
    print(f"Exact parity rate            : {parity_rate:.4f}%")
    print(f"Insufficient history         : {insufficient_count}")
    print(f"Cached Parquet files         : {len(cache.frames)}")
    print("----------------------------------------------")

    print("\nMISMATCH EXAMPLES")

    mismatches = [row for row in results if row["status"] == "RV_MISMATCH"]

    for row in mismatches[:10]:
        print(
            row["snapshot_id"],
            "captured=",
            row["captured_rv_1m_30"],
            "replayed=",
            row["replayed_rv"],
            "difference=",
            row["absolute_difference"],
            "closes=",
            row["close_count"],
            "returns=",
            row["return_count"],
            "close_matches=",
            row["close_matches"],
        )

    print("\nINSUFFICIENT HISTORY EXAMPLES")

    insufficient = [row for row in results if row["status"] == "INSUFFICIENT"]

    for row in insufficient[:10]:
        print(
            row["snapshot_id"],
            "closes=",
            row["close_count"],
            "returns=",
            row["return_count"],
            "feature_ts=",
            row["feature_ts"],
        )

    errors = [row for row in results if row["status"] == "ERROR"]

    if errors:
        print("\nERROR EXAMPLES")

        for row in errors[:10]:
            print(
                row["snapshot_id"],
                row["error"],
            )

    print(f"\nCSV report written: {output}")

    # An audit can complete successfully while identifying parity exceptions.
    # Return nonzero only for execution/data-integrity errors.
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
