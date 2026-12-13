from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import run_medallion_store_owner as owner


class _FakeConsumer:
    def run_once(self) -> list[dict[str, object]]:
        return [{"status": "NOOP"}]


def test_owner_once_writes_console_output_to_rotating_log(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    log_path = tmp_path / "logs" / "owner.log"
    monkeypatch.setattr(owner, "configured_consumer", lambda **_: _FakeConsumer())

    result = owner.main(
        [
            "--code-revision",
            "test-revision",
            "--once",
            "--log-file",
            str(log_path),
            "--disable-native-surface",
            "--report-dir",
            str(tmp_path / "reports" / "medallion" / "owner-runs"),
        ]
    )

    captured = capsys.readouterr()
    assert result == 0
    assert '"event":"OWNER_STARTING"' in captured.out
    assert '"status": "SUCCESS"' in captured.out
    assert '"event":"OWNER_EXITING"' in captured.out
    log_text = log_path.read_text(encoding="utf-8")
    assert '"event":"OWNER_STARTING"' in log_text
    assert '"status": "NOOP"' in log_text
    assert '"event":"OWNER_EXITING"' in log_text
    report_files = list((tmp_path / "reports" / "medallion" / "owner-runs").glob("*/summary.*"))
    assert {path.name for path in report_files} == {"summary.json", "summary.md"}
    summary = json.loads((report_files[0].parent / "summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "SUCCESS"
    assert summary["status_counts"] == {"NOOP": 1}


def test_owner_log_path_is_explicitly_reported(tmp_path: Path, monkeypatch, capsys) -> None:
    log_path = tmp_path / "owner.log"
    monkeypatch.setattr(owner, "configured_consumer", lambda **_: _FakeConsumer())

    owner.main(
        [
            "--code-revision",
            "abc",
            "--once",
            "--log-file",
            str(log_path),
            "--report-dir",
            str(tmp_path / "reports"),
        ]
    )

    captured = capsys.readouterr()
    start_line = next(line for line in captured.out.splitlines() if "OWNER_STARTING" in line)
    start_record = json.loads(start_line)
    assert start_record["log_file"] == str(log_path.resolve())


def test_owner_persists_failure_reason_and_traceback(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    log_path = tmp_path / "owner-failure.log"

    class _FailingConsumer:
        def run_once(self) -> list[dict[str, object]]:
            raise RuntimeError("injected ingestion failure")

    monkeypatch.setattr(owner, "configured_consumer", lambda **_: _FailingConsumer())

    with pytest.raises(RuntimeError, match="injected ingestion failure"):
        owner.main(
            [
                "--code-revision",
                "test-revision",
                "--once",
                "--log-file",
                str(log_path),
                "--report-dir",
                str(tmp_path / "reports" / "medallion" / "owner-runs"),
            ]
        )

    captured = capsys.readouterr()
    log_text = log_path.read_text(encoding="utf-8")
    assert "OWNER_FAILED" in log_text
    assert "injected ingestion failure" in log_text
    assert "Traceback (most recent call last)" in log_text
    assert "OWNER_EXITING" in log_text
    assert "injected ingestion failure" in captured.err
    reports = list((tmp_path / "reports" / "medallion" / "owner-runs").glob("*/summary.json"))
    assert len(reports) == 1
    summary = json.loads(reports[0].read_text(encoding="utf-8"))
    assert summary["status"] == "FAILED"
    assert summary["error"]["type"] == "RuntimeError"


def test_owner_returns_partial_exit_code_and_persists_warning_summary(
    tmp_path: Path,
    monkeypatch,
) -> None:
    class _PartialConsumer:
        def run_once(self) -> list[dict[str, object]]:
            return [
                {
                    "status": "BLOCKED",
                    "family": "analytics_warmup",
                    "reason": "governed calendar unavailable",
                }
            ]

    monkeypatch.setattr(owner, "configured_consumer", lambda **_: _PartialConsumer())
    result = owner.main(
        [
            "--code-revision",
            "test-revision",
            "--once",
            "--log-file",
            str(tmp_path / "owner.log"),
            "--report-dir",
            str(tmp_path / "reports"),
        ]
    )

    reports = list((tmp_path / "reports").glob("*/summary.json"))
    assert result == 2
    assert len(reports) == 1
    summary = json.loads(reports[0].read_text(encoding="utf-8"))
    assert summary["status"] == "PARTIAL"
    assert summary["warnings"][0]["reason"] == "governed calendar unavailable"


def test_owner_once_publishes_optional_redis_lifecycle(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from types import SimpleNamespace

    from nse_quant.core.settings import RedisSettings

    class _FakeHeartbeat:
        def __init__(self) -> None:
            self.statuses: list[str] = []
            self.final_status: str | None = None

        def publish(self, status: str) -> None:
            self.statuses.append(status)

        def close(self, final_status: str | None = None) -> None:
            self.final_status = final_status

    heartbeat = _FakeHeartbeat()
    monkeypatch.setattr(
        owner,
        "load_settings",
        lambda: SimpleNamespace(redis_url="redis://127.0.0.1:6379/0", redis=RedisSettings(enabled=True)),
    )
    monkeypatch.setattr(
        owner.RedisProcessHeartbeatWorker,
        "from_url",
        classmethod(lambda _cls, *_args, **_kwargs: heartbeat),
    )
    monkeypatch.setattr(owner, "configured_consumer", lambda **_: _FakeConsumer())

    result = owner.main(
        [
            "--code-revision",
            "test-revision",
            "--once",
            "--log-file",
            str(tmp_path / "owner.log"),
            "--report-dir",
            str(tmp_path / "reports"),
        ]
    )

    assert result == 0
    assert heartbeat.statuses == ["running"]
    assert heartbeat.final_status == "stopped"


def test_owner_heartbeat_thread_refreshes_redis_liveness(monkeypatch) -> None:
    class _StopAfterTwoWaits:
        def __init__(self) -> None:
            self.calls = 0

        def wait(self, _interval: float) -> bool:
            self.calls += 1
            return self.calls > 2

    class _FakeHeartbeat:
        def __init__(self) -> None:
            self.statuses: list[str] = []

        def publish(self, status: str) -> None:
            self.statuses.append(status)

    heartbeat = _FakeHeartbeat()
    emitted: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        owner,
        "_emit",
        lambda event, **fields: emitted.append((event, fields)),
    )
    owner._heartbeat(
        _StopAfterTwoWaits(),
        5.0,
        "test-run",
        0.0,
        ["run_once"],
        heartbeat,
    )

    assert heartbeat.statuses == ["running", "running"]
    assert [event for event, _fields in emitted] == ["OWNER_PROCESS_ALIVE", "OWNER_PROCESS_ALIVE"]
    assert all(fields["current_stage"] == "run_once" for _event, fields in emitted)


def test_owner_failure_publishes_failed_redis_terminal_status(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from types import SimpleNamespace

    from nse_quant.core.settings import RedisSettings

    class _FakeHeartbeat:
        final_status: str | None = None

        def publish(self, _status: str) -> None:
            return None

        def close(self, final_status: str | None = None) -> None:
            self.final_status = final_status

    class _FailingConsumer:
        def run_once(self) -> list[dict[str, object]]:
            raise RuntimeError("injected owner failure")

    heartbeat = _FakeHeartbeat()
    monkeypatch.setattr(
        owner,
        "load_settings",
        lambda: SimpleNamespace(redis_url="redis://127.0.0.1:6379/0", redis=RedisSettings(enabled=True)),
    )
    monkeypatch.setattr(
        owner.RedisProcessHeartbeatWorker,
        "from_url",
        classmethod(lambda _cls, *_args, **_kwargs: heartbeat),
    )
    monkeypatch.setattr(owner, "configured_consumer", lambda **_: _FailingConsumer())

    with pytest.raises(RuntimeError, match="injected owner failure"):
        owner.main(
            [
                "--code-revision",
                "test-revision",
                "--once",
                "--log-file",
                str(tmp_path / "owner.log"),
                "--report-dir",
                str(tmp_path / "reports"),
            ]
        )

    assert heartbeat.final_status == "failed"
