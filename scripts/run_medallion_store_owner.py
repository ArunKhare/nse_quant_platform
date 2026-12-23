"""Run the sole continuous writer for the unified Medallion DuckDB."""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import threading
import time
import traceback
from contextlib import suppress
from datetime import UTC, datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Protocol, TextIO

import orjson

from nse_quant.core.settings import Settings, load_settings
from nse_quant.data_platform.medallion_capture_consumer import configured_consumer
from nse_quant.data_platform.medallion_owner_run_report import (
    build_run_summary,
    new_run_id,
    write_run_summary,
)
from nse_quant.ops.redis_heartbeat import RedisProcessHeartbeatWorker

_PLAIN_LOG_RE = re.compile(
    r"^(?P<logged_at>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?)\s+"
    r"\[(?P<level>[A-Z]+)\]\s+(?P<logger>[^:]+):\s?(?P<message>.*)$"
)


def _dumps(payload: dict[str, Any], *, pretty: bool = False) -> str:
    option = orjson.OPT_SORT_KEYS | (orjson.OPT_INDENT_2 if pretty else 0)
    return orjson.dumps(payload, option=option).decode("utf-8")


def _line_to_jsonl(line: str, *, stream_name: str, pid: int) -> str:
    """Normalize a console line into a single-line JSONL record for file logs."""
    stripped = line.strip()
    if stripped.startswith("{") and stripped.endswith("}"):
        with suppress(orjson.JSONDecodeError):
            parsed = orjson.loads(stripped)
            if isinstance(parsed, dict):
                parsed.setdefault("timestamp", _utc_now())
                parsed.setdefault("pid", pid)
                parsed.setdefault("stream", stream_name)
                return _dumps(parsed, pretty=False)

    match = _PLAIN_LOG_RE.match(line)
    if match:
        payload: dict[str, Any] = {
            "event": "LOG_MESSAGE",
            "timestamp": _utc_now(),
            "logged_at": match.group("logged_at"),
            "level": match.group("level"),
            "logger": match.group("logger").strip(),
            "message": match.group("message"),
            "pid": pid,
            "stream": stream_name,
        }
        return _dumps(payload, pretty=False)

    payload = {
        "event": "CONSOLE_LINE",
        "timestamp": _utc_now(),
        "message": line,
        "pid": pid,
        "stream": stream_name,
    }
    return _dumps(payload, pretty=False)


class _Tee:
    """Thread-safe stream splitter writing console output to a JSONL rotating log."""

    def __init__(
        self,
        console: TextIO,
        handler: RotatingFileHandler,
        *,
        stream_name: str = "stdout",
    ) -> None:
        self.console = console
        self.handler = handler
        self.stream_name = stream_name
        self.pending = ""
        self._lock = threading.Lock()

    def write(self, value: str) -> int:
        with self._lock:
            console_written = self.console.write(value)
            self.pending += value
            while "\n" in self.pending:
                line, self.pending = self.pending.split("\n", 1)
                self._write_log_line(line)
            return console_written

    def _write_log_line(self, line: str) -> None:
        if not line.strip():
            return
        jsonl_line = _line_to_jsonl(
            line,
            stream_name=self.stream_name,
            pid=os.getpid(),
        )
        record = logging.LogRecord(
            name="medallion_store_owner",
            level=logging.DEBUG,
            pathname="",
            lineno=0,
            msg=jsonl_line,
            args=(),
            exc_info=None,
        )
        self.handler.emit(record)

    def flush(self) -> None:
        with self._lock:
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


class _Waiter(Protocol):
    def wait(self, timeout: float) -> bool: ...


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _emit(
    event: str,
    *,
    pretty: bool = False,
    stream: TextIO | _Tee | None = None,
    **fields: Any,
) -> None:
    payload = {"event": event, "timestamp": _utc_now(), "pid": os.getpid(), **fields}
    print(_dumps(payload, pretty=pretty), file=stream or sys.stdout, flush=True)


def _configure_internal_logging(log_level: str, console_stream: _Tee | None = None) -> None:
    """Surface internal nse_quant and structlog output to console (JSONL-wrapped by _Tee)."""
    level = getattr(logging, log_level.upper(), logging.INFO)
    root = logging.getLogger()
    if not root.handlers:
        stream_handler = logging.StreamHandler(console_stream or sys.stdout)
        stream_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s"))
        root.addHandler(stream_handler)
    root.setLevel(level)
    logging.getLogger("nse_quant").setLevel(level)


def _start_optional_redis_heartbeat(
    *,
    settings: Settings,
    run_id: str,
    ttl_seconds: int = 90,
) -> RedisProcessHeartbeatWorker | None:
    """Start non-authoritative Redis telemetry using already-loaded settings."""
    try:
        redis_settings = settings.redis
        if not redis_settings.enabled:
            return None
        return RedisProcessHeartbeatWorker.from_url(
            settings.redis_url,
            role="medallion_store_owner",
            run_id=run_id,
            ttl_seconds=ttl_seconds,
            connect_timeout_seconds=redis_settings.connect_timeout_seconds,
            socket_timeout_seconds=redis_settings.socket_timeout_seconds,
            health_check_interval_seconds=redis_settings.health_check_interval_seconds,
            retry_initial_seconds=redis_settings.retry_initial_seconds,
            retry_max_seconds=redis_settings.retry_max_seconds,
            worker_join_timeout_seconds=redis_settings.worker_join_timeout_seconds,
        )
    except Exception as exc:  # noqa: BLE001
        _emit("REDIS_HEARTBEAT_UNAVAILABLE", error_type=type(exc).__name__)
        return None


def _publish_optional_redis_heartbeat(
    heartbeat: RedisProcessHeartbeatWorker | None,
    status: str,
) -> RedisProcessHeartbeatWorker | None:
    """Queue liveness without waiting for Redis network I/O."""
    if heartbeat is None:
        return None
    try:
        heartbeat.publish(status)
        return heartbeat
    except Exception as exc:  # noqa: BLE001
        _emit("REDIS_HEARTBEAT_UNAVAILABLE", error_type=type(exc).__name__)
        with suppress(Exception):
            heartbeat.close()
        return None


def _close_optional_redis_heartbeat(
    heartbeat: RedisProcessHeartbeatWorker | None,
    final_status: str,
) -> None:
    if heartbeat is None:
        return
    try:
        heartbeat.close(final_status=final_status)
    except Exception as exc:  # noqa: BLE001
        _emit("REDIS_HEARTBEAT_SHUTDOWN_FAILED", error_type=type(exc).__name__)


def _heartbeat(
    stop: _Waiter,
    interval: float,
    run_id: str,
    start_perf: float,
    stage_ref: list[str],
    redis_heartbeat: RedisProcessHeartbeatWorker | None,
) -> None:
    """Emit periodic liveness and current stage telemetry so long passes are visible."""
    while not stop.wait(interval):
        redis_heartbeat = _publish_optional_redis_heartbeat(redis_heartbeat, "running")
        _emit(
            "OWNER_PROCESS_ALIVE",
            run_id=run_id,
            current_stage=stage_ref[0],
            elapsed_seconds=round(time.perf_counter() - start_perf, 2),
            poll_seconds=interval,
        )


def main(argv: list[str] | None = None) -> int:
    t0 = time.perf_counter()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--code-revision", required=True)
    parser.add_argument("--actor", default="medallion_store_owner")
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Internal nse_quant logger verbosity (default: INFO)",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=Path("logs/medallion-store-owner.log"),
        help="Append JSONL console output to this rotating log (default: logs/medallion-store-owner.log)",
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
    sys.stdout = _Tee(original_stdout, handler, stream_name="stdout")
    sys.stderr = _Tee(original_stderr, handler, stream_name="stderr")

    _configure_internal_logging(args.log_level, console_stream=sys.stdout)

    run_id = new_run_id()
    started_at = datetime.now(UTC)
    current_stage = ["boot"]

    _emit(
        "OWNER_STARTING",
        code_revision=args.code_revision,
        run_id=run_id,
        report_dir=str(args.report_dir.resolve()),
        actor=args.actor,
        poll_seconds=args.poll_seconds,
        mode="once" if args.once else "continuous",
        native_surface_enabled=not args.disable_native_surface,
        log_level=args.log_level,
        log_file=str(args.log_file.resolve()),
    )

    t_settings = time.perf_counter()
    settings = load_settings()
    _emit(
        "OWNER_STAGE_COMPLETE",
        run_id=run_id,
        stage="load_settings",
        duration_ms=round((time.perf_counter() - t_settings) * 1000, 2),
        redis_enabled=settings.redis.enabled,
    )

    heartbeat_stop = threading.Event()
    heartbeat_interval = max(args.poll_seconds, 5.0)
    redis_settings = settings.redis
    redis_heartbeat = _start_optional_redis_heartbeat(
        settings=settings,
        run_id=run_id,
        ttl_seconds=max(
            redis_settings.heartbeat_ttl_seconds,
            int(heartbeat_interval * redis_settings.heartbeat_ttl_multiplier),
        ),
    )

    heartbeat_thread = threading.Thread(
        target=_heartbeat,
        args=(heartbeat_stop, heartbeat_interval, run_id, t0, current_stage, redis_heartbeat),
        name="medallion-owner-heartbeat",
        daemon=True,
    )
    heartbeat_thread.start()

    owner_final_status = "failed"
    outcomes: list[dict[str, object]] = []

    def persist_report(
        status: str | None = None,
        *,
        error_type: str | None = None,
        error: str | None = None,
    ) -> dict[str, object]:
        t_rep = time.perf_counter()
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
        _emit(
            "OWNER_REPORT_WRITTEN",
            run_id=run_id,
            status=summary["status"],
            duration_ms=round((time.perf_counter() - t_rep) * 1000, 2),
            json_report=str(json_path.resolve()),
            markdown_report=str(markdown_path.resolve()),
        )
        return summary

    try:
        current_stage[0] = "configured_consumer"
        t_init = time.perf_counter()
        consumer = configured_consumer(
            code_revision=args.code_revision,
            actor=args.actor,
            poll_seconds=args.poll_seconds,
            enable_native_surface=not args.disable_native_surface,
        )
        _emit(
            "OWNER_STAGE_COMPLETE",
            run_id=run_id,
            stage="configured_consumer",
            consumer_class=type(consumer).__name__,
            duration_ms=round((time.perf_counter() - t_init) * 1000, 2),
        )

        redis_heartbeat = _publish_optional_redis_heartbeat(redis_heartbeat, "running")

        if args.once:
            current_stage[0] = "run_once"
            _emit("OWNER_STAGE_START", run_id=run_id, stage="run_once")
            t_run = time.perf_counter()
            outcomes = consumer.run_once()
            _emit(
                "OWNER_STAGE_COMPLETE",
                run_id=run_id,
                stage="run_once",
                outcome_count=len(outcomes),
                duration_ms=round((time.perf_counter() - t_run) * 1000, 2),
            )

            current_stage[0] = "persist_report"
            summary = persist_report()
            _emit(
                "OWNER_ONCE_SUMMARY",
                pretty=True,
                status=summary["status"],
                run_id=run_id,
                total_duration_ms=round((time.perf_counter() - t0) * 1000, 2),
                outcomes=outcomes,
            )
            owner_final_status = "stopped"
            return 2 if summary["status"] in {"PARTIAL", "FAILED"} else 0

        current_stage[0] = "run_forever"
        _emit("OWNER_STAGE_START", run_id=run_id, stage="run_forever")
        consumer.run_forever()
        summary = persist_report()
        owner_final_status = "stopped"
        return 2 if summary["status"] in {"PARTIAL", "FAILED"} else 0

    except KeyboardInterrupt:
        _emit("OWNER_STOPPED", run_id=run_id, stage=current_stage[0], reason="keyboard_interrupt")
        owner_final_status = "stopped"
        try:
            persist_report(
                error_type="KeyboardInterrupt",
                error="Owner process interrupted by operator",
            )
        except Exception as report_exc:
            _emit(
                "OWNER_REPORT_FAILED",
                stream=sys.stderr,
                run_id=run_id,
                error_type=type(report_exc).__name__,
                reason=str(report_exc)[:1024],
            )
        return 130
    except Exception as exc:
        _emit(
            "OWNER_FAILED",
            stream=sys.stderr,
            run_id=run_id,
            stage=current_stage[0],
            error_type=type(exc).__name__,
            reason=str(exc)[:1024],
        )
        traceback.print_exc(file=sys.stderr)
        try:
            persist_report("FAILED", error_type=type(exc).__name__, error=str(exc))
        except Exception as report_exc:
            _emit(
                "OWNER_REPORT_FAILED",
                stream=sys.stderr,
                run_id=run_id,
                error_type=type(report_exc).__name__,
                reason=str(report_exc)[:1024],
            )
        raise
    finally:
        heartbeat_stop.set()
        heartbeat_thread.join(timeout=2)
        _close_optional_redis_heartbeat(redis_heartbeat, owner_final_status)
        _emit(
            "OWNER_EXITING",
            run_id=run_id,
            total_duration_ms=round((time.perf_counter() - t0) * 1000, 2),
        )
        sys.stdout = original_stdout
        sys.stderr = original_stderr
        handler.flush()
        handler.close()


if __name__ == "__main__":
    raise SystemExit(main())
