from __future__ import annotations

import argparse
import time
from datetime import UTC, datetime
from pathlib import Path

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.json_codec import JSONDecodeError, loads
from nse_quant.ops.notifier import Notifier, NullNotifier


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Watch medallion_store_owner log and alert via Telegram")
    parser.add_argument(
        "--log-file",
        type=Path,
        default=Path(r"C:\Projects\nse_quant_platform\logs\medallion-store-owner.log"),
    )
    parser.add_argument("--poll-seconds", type=float, default=2.0)
    parser.add_argument("--stall-seconds", type=float, default=180.0)
    parser.add_argument("--from-start", action="store_true", help="Scan existing lines once before tailing")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def _parse_json_event(line: str) -> dict | None:
    idx = line.find("{")
    if idx == -1:
        return None
    try:
        obj = loads(line[idx:])
        return obj if isinstance(obj, dict) else None
    except JSONDecodeError:
        return None


def main() -> int:
    args = parse_args()
    settings = get_settings()
    enabled = False if args.dry_run else bool(settings.notifier.enabled and settings.notifier.telegram.enabled)
    notifier = Notifier(enabled=True) if enabled else NullNotifier()

    seen_keys: set[str] = set()
    last_heartbeat_mono = time.monotonic()
    stall_alerted = False

    while not args.log_file.exists():
        time.sleep(args.poll_seconds)

    with args.log_file.open("r", encoding="utf-8", errors="replace") as fh:
        if not args.from_start:
            fh.seek(0, 2)

        while True:
            line = fh.readline()
            if not line:
                if (time.monotonic() - last_heartbeat_mono) >= args.stall_seconds and not stall_alerted:
                    msg = (
                        "Medallion owner heartbeat stalled\n"
                        f"Log: {args.log_file}\n"
                        f"No OWNER_PROCESS_ALIVE for {int(args.stall_seconds)}s\n"
                        f"At: {datetime.now(UTC).isoformat()}"
                    )
                    if notifier.send(msg):
                        stall_alerted = True
                time.sleep(args.poll_seconds)
                continue

            line = line.strip()
            if not line:
                continue

            ev = _parse_json_event(line)
            event_name = ev.get("event") if ev is not None else None

            if event_name == "OWNER_PROCESS_ALIVE":
                last_heartbeat_mono = time.monotonic()
                stall_alerted = False
                continue

            alert_msg: str | None = None
            dedup_key: str | None = None

            if ev is not None and event_name == "CAPTURE_SESSION_INGESTION_COMPLETED":
                session_id = ev.get("session_id", "unknown")
                status = ev.get("status", "unknown")
                silver_status = ev.get("silver_status", "unknown")
                segments = ev.get("segment_count", "?")
                records = ev.get("record_count", "?")
                dedup_key = f"completed:{session_id}:{ev.get('job   _id', '')}"
                alert_msg = (
                    "Medallion session ingested\n"
                    f"Session: {session_id}\n"
                    f"Status: {status} (silver={silver_status})\n"
                    f"Segments/Records: {segments}/{records}"
                )
            elif ev is not None and event_name == "CAPTURE_SESSION_SILVER_REPLAYED":
                session_id = ev.get("session_id", "unknown")
                dedup_key = f"silver:{session_id}:{ev.get('parent_job_id', '')}"
                alert_msg = (
                    "Medallion Silver replay completed\n"
                    f"Session: {session_id}\n"
                    f"Silver status: {ev.get('silver_status', 'unknown')}"
                )
            elif "ERROR" in line or "CRITICAL" in line or "Traceback" in line:
                dedup_key = f"err:{hash(line)}"
                alert_msg = f"Medallion owner error:\n{line[:800]}"

            if alert_msg and dedup_key and dedup_key not in seen_keys and notifier.send(alert_msg):
                seen_keys.add(dedup_key)


if __name__ == "__main__":
    raise SystemExit(main())
