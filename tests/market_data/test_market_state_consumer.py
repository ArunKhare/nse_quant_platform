from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from nse_quant.market_data import market_state_publication
from nse_quant.market_data import quack_snapshot_boundary
from nse_quant.market_data.market_state_consumer import read_published_market_state_payload


def test_reader_returns_validated_file_snapshot_when_quack_is_disabled(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload: dict[str, Any] = {"snapshot_id": "file-1"}
    calls: list[tuple[Path, float]] = []

    def read_file(root: Path, *, max_age_seconds: float) -> dict[str, Any]:
        calls.append((root, max_age_seconds))
        return payload

    monkeypatch.setattr("nse_quant.market_data.market_state_consumer.read_latest_market_state_snapshot", read_file)

    result = read_published_market_state_payload(
        market_state_root=tmp_path,
        max_age_seconds=5,
    )

    assert result is payload
    assert calls == [(tmp_path, 5)]


def test_reader_requires_exact_quack_snapshot_without_file_fallback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    file_payload: dict[str, Any] = {"snapshot_id": "file-1"}
    quack_payload: dict[str, Any] = {"snapshot_id": "quack-2"}
    session = object()
    calls: list[tuple[Any, float]] = []

    monkeypatch.setattr(
        "nse_quant.market_data.market_state_consumer.read_latest_market_state_snapshot",
        lambda *_args, **_kwargs: file_payload,
    )

    def read_quack(actual_session: Any, *, max_age_seconds: float) -> dict[str, Any]:
        calls.append((actual_session, max_age_seconds))
        return quack_payload

    def require_exact(
        actual_quack: dict[str, Any],
        actual_file: dict[str, Any],
    ) -> dict[str, Any]:
        assert actual_quack is quack_payload
        assert actual_file is file_payload
        raise ValueError("market_state_snapshot_identity_mismatch")

    monkeypatch.setattr(quack_snapshot_boundary, "read_market_state_snapshot", read_quack)
    monkeypatch.setattr(quack_snapshot_boundary, "require_exact_market_state_snapshot", require_exact)

    with pytest.raises(ValueError, match="market_state_snapshot_identity_mismatch"):
        read_published_market_state_payload(
            market_state_root=tmp_path,
            max_age_seconds=5,
            quack_session=session,
            quack_max_age_seconds=3,
        )

    assert calls == [(session, 3)]


@pytest.mark.parametrize("invalid_age", [None, 0, -1, float("nan"), float("inf"), True])
def test_reader_rejects_invalid_quack_freshness_policy(
    tmp_path: Path,
    invalid_age: Any,
) -> None:
    with pytest.raises(ValueError, match="quack_max_age_seconds"):
        read_published_market_state_payload(
            market_state_root=tmp_path,
            max_age_seconds=5,
            quack_session=object(),
            quack_max_age_seconds=invalid_age,
        )
