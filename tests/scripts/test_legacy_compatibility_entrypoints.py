from __future__ import annotations

from collections.abc import Callable

import pytest

from nse_quant.core import loop as legacy_core_loop
from scripts import run_platform as legacy_platform


@pytest.mark.parametrize(
    "entrypoint",
    [legacy_core_loop.main, legacy_platform.main],
    ids=["nse-quant-core-loop", "run-platform"],
)
def test_legacy_compatibility_entrypoints_are_quarantined(
    entrypoint: Callable[[], int],
) -> None:
    with pytest.raises(RuntimeError, match="legacy .* runner quarantined"):
        entrypoint()


def test_quarantined_entrypoints_do_not_expose_legacy_store_constructor() -> None:
    assert not hasattr(legacy_core_loop, "DuckDBStore")
    assert not hasattr(legacy_platform, "DuckDBStore")


def test_paper_loop_rejects_legacy_persisted_chain_replay() -> None:
    from scripts.run_paper_loop import _reject_legacy_replay_mode

    with pytest.raises(
        RuntimeError,
        match="legacy_persisted_chain_replay_quarantined",
    ):
        _reject_legacy_replay_mode("legacy-replay.json")


def test_paper_loop_keeps_medallion_live_mode_available() -> None:
    from scripts.run_paper_loop import _reject_legacy_replay_mode

    _reject_legacy_replay_mode(None)
