"""Independent live option-stream Bronze -> Silver -> Gold worker.

Run this process separately from kite_stream. It never opens market_data.duckdb
and never acquires data from Kite. Bronze is opened read-only only while a
bounded batch of exact payloads is copied into memory; Silver and Gold each
have this worker as their sole writer.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any

import duckdb

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.live_option_stream_bronze import (
    option_stream_bronze_path,
    resolve_code_revision,
)
from nse_quant.data_platform.option_stream_gold import (
    build_option_chain_features,
    initialize_option_chain_gold,
    register_option_chain_gold_contract,
)
from nse_quant.ops.paper_loop_lock import OperationalProcessLock
from scripts.migration.build_option_stream_silver import (
    already_built,
    build_silver_snapshot,
    ensure_silver,
    live_bronze_snapshot_ids,
    read_bronze_payload,
    revision_id_for,
)

MAX_SILVER_BATCH = 100


def _paths(settings: Any) -> tuple[Path, Path, Path]:
    bronze = option_stream_bronze_path(settings)
    silver = (
        Path(settings.medallion.silver.root_path).expanduser()
        / "option_stream"
        / "option_stream_silver.duckdb"
    )
    gold = (
        Path(settings.medallion.gold.root_path).expanduser()
        / "option_stream"
        / "option_stream_gold.duckdb"
    )
    resolved = (bronze.resolve(), silver.resolve(), gold.resolve())
    if len(set(resolved)) != 3:
        raise ValueError("OPTION_STREAM_MEDALLION_STORES_MUST_BE_SEPARATE")
    if settings.medallion.silver.enabled is not True or settings.medallion.gold.enabled is not True:
        raise ValueError("OPTION_STREAM_MEDALLION_SILVER_AND_GOLD_MUST_BE_ENABLED")
    return bronze, silver, gold


def process_once(
    *,
    bronze_path: Path,
    silver: duckdb.DuckDBPyConnection,
    gold: duckdb.DuckDBPyConnection,
    actor_id: str,
    code_revision: str,
) -> dict[str, int]:
    """Process at most one bounded batch without holding Bronze during Silver writes."""
    pending: list[tuple[tuple[str, str, str, str, str], bytes]] = []
    with duckdb.connect(str(bronze_path), read_only=True) as bronze:
        BronzeEventStore(bronze).verify_target()
        candidates = live_bronze_snapshot_ids(bronze)
        for pins in candidates:
            source_label, snapshot_id, capture_event_id, envelope_hash, recording_fingerprint = pins
            revision_id = revision_id_for(
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
                recording_fingerprint=recording_fingerprint,
            )
            if already_built(silver, revision_id=revision_id):
                continue
            payload = read_bronze_payload(
                bronze,
                source_label=source_label,
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
                expected_recording_fingerprint=recording_fingerprint,
            )
            pending.append((pins, payload))
            if len(pending) >= MAX_SILVER_BATCH:
                break

    built = 0
    skipped = 0
    for pins, payload in pending:
        source_label, snapshot_id, capture_event_id, envelope_hash, recording_fingerprint = pins
        result = build_silver_snapshot(
            None,
            silver,
            source_label=source_label,
            snapshot_id=snapshot_id,
            capture_event_id=capture_event_id,
            envelope_hash=envelope_hash,
            recording_fingerprint=recording_fingerprint,
            actor_id=actor_id,
            code_revision=code_revision,
            payload=payload,
        )
        if result["status"] == "SKIPPED":
            skipped += 1
        else:
            built += 1

    gold_built = 0
    if built:
        receipt = build_option_chain_features(
            silver,
            gold,
            actor_id=actor_id,
            code_revision=code_revision,
        )
        gold_built = int(receipt["built"])
    return {
        "bronze_candidates": len(candidates),
        "silver_built": built,
        "silver_skipped": skipped,
        "gold_built": gold_built,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="Process one batch and exit")
    parser.add_argument("--poll-seconds", type=float, default=5.0)
    parser.add_argument("--actor-id", default="option_stream_medallion")
    parser.add_argument("--code-revision", default=None)
    args = parser.parse_args(argv)
    if args.poll_seconds <= 0:
        parser.error("--poll-seconds must be positive")

    settings = get_settings()
    bronze_path, silver_path, gold_path = _paths(settings)
    if not args.actor_id.strip():
        parser.error("--actor-id cannot be empty")
    code_revision = args.code_revision or resolve_code_revision()
    if len(code_revision) != 40 or any(char not in "0123456789abcdef" for char in code_revision):
        parser.error("--code-revision must be a lowercase 40-character Git SHA")

    silver_path.parent.mkdir(parents=True, exist_ok=True)
    gold_path.parent.mkdir(parents=True, exist_ok=True)
    lock = OperationalProcessLock(silver_path.with_suffix(".lock"), role="option_stream_medallion")
    lock.acquire()
    silver: duckdb.DuckDBPyConnection | None = None
    gold: duckdb.DuckDBPyConnection | None = None
    try:
        silver = duckdb.connect(str(silver_path))
        ensure_silver(silver)
        gold = duckdb.connect(str(gold_path))
        initialize_option_chain_gold(gold)
        register_option_chain_gold_contract(gold)
        while True:
            if not bronze_path.is_file():
                result = {"bronze_candidates": 0, "silver_built": 0, "silver_skipped": 0, "gold_built": 0}
            else:
                try:
                    result = process_once(
                        bronze_path=bronze_path,
                        silver=silver,
                        gold=gold,
                        actor_id=args.actor_id,
                        code_revision=code_revision,
                    )
                except duckdb.IOException as exc:
                    # Kite opens Bronze only for a short append transaction.
                    # A transient cross-process file-lock collision is retried.
                    print(f"Bronze temporarily busy; retrying: {exc}", flush=True)
                    result = {"bronze_candidates": 0, "silver_built": 0, "silver_skipped": 0, "gold_built": 0}
            if any(result.values()):
                print(result, flush=True)
            if args.once:
                return 0
            time.sleep(args.poll_seconds)
    except KeyboardInterrupt:
        return 0
    finally:
        if gold is not None:
            gold.close()
        if silver is not None:
            silver.close()
        lock.release()


if __name__ == "__main__":
    raise SystemExit(main())
