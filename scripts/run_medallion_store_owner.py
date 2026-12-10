"""Run the sole continuous writer for the unified Medallion DuckDB."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import threading
import traceback
from datetime import UTC, datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import TextIO

from nse_quant.data_platform.medallion_capture_consumer import configured_consumer
from nse_quant.data_platform.medallion_owner_run_report import (
    build_run_summary,
    new_run_id,
    write_run_summary,
)


class _Tee:
    """Write console output to both the original stream and a rotating log."""

    def __init__(self, console: TextIO, handler: RotatingFileHandler) -> None:
        self.console = console
        self.handler = handler
        self.pending = ""

    def write(self, value: str) -> int:
        console_written = self.console.write(value)
        self.pending += value
        while "\n" in self.pending:
            line, self.pending = self.pending.split("\n", 1)
            self._write_log_line(line)
        return console_written

    def _write_log_line(self, line: str) -> None:
        record = logging.LogRecord(
            name="medallion_store_owner",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg=line,
            args=(),
            exc_info=None,
        )
        self.handler.emit(record)

    def flush(self) -> None:
        self.console.flush()
        if self.pending:
            self._write_log_line(self.pending)
            self.pending = ""
        self.handler.flush()

    def isatty(self) -> bool:
        return self.console.isatty()

    @property
    def encoding(self) -> str:
        return self.console.encoding or "utf-8"


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _heartbeat(stop: threading.Event, interval: float) -> None:
    """Emit process-liveness heartbeats; these do not imply a cycle completed."""
    while not stop.wait(interval):
        print(
            json.dumps(
                {
                    "event": "OWNER_PROCESS_ALIVE",
                    "timestamp": _utc_now(),
                    "pid": os.getpid(),
                    "poll_seconds": interval,
                },
                sort_keys=True,
            ),
            flush=True,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--code-revision", required=True)
    parser.add_argument("--actor", default="medallion_store_owner")
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    parser.add_argument(
        "--log-file",
        type=Path,
        default=Path("logs/medallion-store-owner.log"),
        help="Append console output to this rotating log (default: logs/medallion-store-owner.log)",
    )
    parser.add_argument(
        "--report-dir",
        type=Path,
        default=Path("reports/medallion/owner-runs"),
        help="Directory for durable per-invocation JSON and Markdown reports",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one discovery/import pass and exit instead of holding the owner process",
    )
    parser.add_argument(
        "--disable-native-surface",
        action="store_true",
        help="Skip optional Kite-backed native surface acquisition for this owner run",
    )
    args = parser.parse_args(argv)
    if args.poll_seconds <= 0:
        parser.error("--poll-seconds must be positive")

    args.log_file.parent.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(
        args.log_file,
        maxBytes=20 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    handler.setFormatter(logging.Formatter("%(message)s"))
    original_stdout, original_stderr = sys.stdout, sys.stderr
    sys.stdout = _Tee(original_stdout, handler)
    sys.stderr = _Tee(original_stderr, handler)
    run_id = new_run_id()
    started_at = datetime.now(UTC)
    print(
        json.dumps(
            {
                "event": "OWNER_STARTING",
                "timestamp": _utc_now(),
                "pid": os.getpid(),
                "code_revision": args.code_revision,
                "run_id": run_id,
                "report_dir": str(args.report_dir.resolve()),
                "actor": args.actor,
                "poll_seconds": args.poll_seconds,
                "mode": "once" if args.once else "continuous",
                "log_file": str(args.log_file.resolve()),
            },
            sort_keys=True,
        ),
        flush=True,
    )

    heartbeat_stop = threading.Event()
    heartbeat_thread: threading.Thread | None = None
    outcomes: list[dict[str, object]] = []

    def persist_report(
        status: str | None = None,
        *,
        error_type: str | None = None,
        error: str | None = None,
    ) -> dict[str, object]:
        finished_at = datetime.now(UTC)
        summary = build_run_summary(
            run_id=run_id,
            code_revision=args.code_revision,
            actor=args.actor,
            mode="once" if args.once else "continuous",
            started_at=started_at,
            finished_at=finished_at,
            outcomes=outcomes,
            terminal_status=status,
            error_type=error_type,
            error=error,
        )
        json_path, markdown_path = write_run_summary(args.report_dir, summary)
        print(
            json.dumps(
                {
                    "event": "OWNER_REPORT_WRITTEN",
                    "run_id": run_id,
                    "status": summary["status"],
                    "json_report": str(json_path.resolve()),
                    "markdown_report": str(markdown_path.resolve()),
                },
                sort_keys=True,
            ),
            flush=True,
        )
        return summary

    try:
        consumer = configured_consumer(
            code_revision=args.code_revision,
            actor=args.actor,
            poll_seconds=args.poll_seconds,
            enable_native_surface=not args.disable_native_surface,
        )
        if args.once:
            outcomes = consumer.run_once()
            summary = persist_report()
            print(
                json.dumps(
                    {"status": summary["status"], "run_id": run_id, "outcomes": outcomes},
                    indent=2,
                ),
                flush=True,
            )
            return 2 if summary["status"] in {"PARTIAL", "FAILED"} else 0
        heartbeat_thread = threading.Thread(
            target=_heartbeat,
            args=(heartbeat_stop, max(args.poll_seconds, 5.0)),
            name="medallion-owner-heartbeat",
            daemon=True,
        )
        heartbeat_thread.start()
        consumer.run_forever()
        summary = persist_report()
        return 2 if summary["status"] in {"PARTIAL", "FAILED"} else 0
    except KeyboardInterrupt:
        print(
            json.dumps(
                {
                    "event": "OWNER_STOPPED",
                    "timestamp": _utc_now(),
                    "reason": "keyboard_interrupt",
                }
            ),
            flush=True,
        )
        try:
            persist_report(
                "INTERRUPTED",
                error_type="KeyboardInterrupt",
                error="Owner process interrupted by operator",
            )
        except Exception as report_exc:
            print(
                json.dumps(
                    {
                        "event": "OWNER_REPORT_FAILED",
                        "timestamp": _utc_now(),
                        "error_type": type(report_exc).__name__,
                        "reason": str(report_exc)[:1024],
                    },
                    sort_keys=True,
                ),
                file=sys.stderr,
                flush=True,
            )
        return 130
    except Exception as exc:
        print(
            json.dumps(
                {
                    "event": "OWNER_FAILED",
                    "timestamp": _utc_now(),
                    "error_type": type(exc).__name__,
                    "reason": str(exc)[:1024],
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
        traceback.print_exc(file=sys.stderr)
        try:
            persist_report("FAILED", error_type=type(exc).__name__, error=str(exc))
        except Exception as report_exc:
            print(
                json.dumps(
                    {
                        "event": "OWNER_REPORT_FAILED",
                        "timestamp": _utc_now(),
                        "error_type": type(report_exc).__name__,
                        "reason": str(report_exc)[:1024],
                    },
                    sort_keys=True,
                ),
                file=sys.stderr,
                flush=True,
            )
        raise
    finally:
        heartbeat_stop.set()
        if heartbeat_thread is not None:
            heartbeat_thread.join(timeout=2)
        print(json.dumps({"event": "OWNER_EXITING", "timestamp": _utc_now()}), flush=True)
        sys.stdout = original_stdout
        sys.stderr = original_stderr
        handler.flush()
        handler.close()


if __name__ == "__main__":
    raise SystemExit(main())
