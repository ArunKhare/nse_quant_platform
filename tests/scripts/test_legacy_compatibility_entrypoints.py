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
