from __future__ import annotations

import subprocess
from types import SimpleNamespace

import pytest

from nse_quant.data_platform import code_revision


def test_resolve_code_revision_returns_verified_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    expected = "a" * 40
    calls: list[dict[str, object]] = []

    def fake_run(*args: object, **kwargs: object) -> SimpleNamespace:
        calls.append(kwargs)
        return SimpleNamespace(stdout=f"{expected}\n")

    monkeypatch.setattr(code_revision.subprocess, "run", fake_run)

    assert code_revision.resolve_code_revision() == expected
    assert calls[0]["check"] is True
    assert calls[0]["capture_output"] is True


def test_resolve_code_revision_rejects_invalid_output(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        code_revision.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(stdout="not-a-commit\n"),
    )

    with pytest.raises(ValueError, match="CAPTURE_CODE_REVISION_INVALID"):
        code_revision.resolve_code_revision()


def test_resolve_code_revision_fails_closed_without_git(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_run(*args: object, **kwargs: object) -> None:
        raise subprocess.CalledProcessError(128, "git")

    monkeypatch.setattr(code_revision.subprocess, "run", fail_run)

    with pytest.raises(ValueError, match="CAPTURE_CODE_REVISION_UNAVAILABLE"):
        code_revision.resolve_code_revision()
