from __future__ import annotations

import json
from pathlib import Path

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
        ]
    )

    captured = capsys.readouterr()
    assert result == 0
    assert '"event": "OWNER_STARTING"' in captured.out
    assert '"status": "COMPLETE"' in captured.out
    assert '"event": "OWNER_EXITING"' in captured.out
    log_text = log_path.read_text(encoding="utf-8")
    assert '"event": "OWNER_STARTING"' in log_text
    assert '"status": "NOOP"' in log_text
    assert '"event": "OWNER_EXITING"' in log_text


def test_owner_log_path_is_explicitly_reported(tmp_path: Path, monkeypatch, capsys) -> None:
    log_path = tmp_path / "owner.log"
    monkeypatch.setattr(owner, "configured_consumer", lambda **_: _FakeConsumer())

    owner.main(["--code-revision", "abc", "--once", "--log-file", str(log_path)])

    captured = capsys.readouterr()
    start_line = next(line for line in captured.out.splitlines() if "OWNER_STARTING" in line)
    start_record = json.loads(start_line)
    assert start_record["log_file"] == str(log_path.resolve())
