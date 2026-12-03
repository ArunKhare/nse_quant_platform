from __future__ import annotations

import pytest

from nse_quant.core import loop as legacy_core_loop
from scripts import run_platform as legacy_platform


@pytest.mark.parametrize(
    "entrypoint",
    [legacy_core_loop, legacy_platform],
    ids=["nse-quant-core-loop", "run-platform"],
)
def test_legacy_compatibility_entrypoints_are_quarantined(entrypoint) -> None:
    with pytest.raises(RuntimeError, match="legacy .* runner quarantined"):
        entrypoint.main()

    assert not hasattr(entrypoint, "DuckDBStore")
