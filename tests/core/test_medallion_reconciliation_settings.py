from __future__ import annotations

import pytest
from pydantic import ValidationError

from nse_quant.core.settings import MedallionReconciliationSettings, get_settings


def test_reconciliation_settings_load_from_governed_yaml() -> None:
    configured = get_settings().medallion.reconciliation

    assert configured.duckdb_threads == 4
    assert configured.duckdb_memory_limit == "2GB"
    assert configured.progress_interval == 1_000


@pytest.mark.parametrize("threads", [0, 17, True])
def test_reconciliation_threads_are_bounded(threads: object) -> None:
    with pytest.raises(ValidationError):
        MedallionReconciliationSettings(duckdb_threads=threads)


@pytest.mark.parametrize("memory_limit", ["0GB", "128MB", "17GB", "2gb", "unbounded"])
def test_reconciliation_memory_limit_is_bounded(memory_limit: str) -> None:
    with pytest.raises(ValidationError):
        MedallionReconciliationSettings(duckdb_memory_limit=memory_limit)


def test_reconciliation_progress_interval_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        MedallionReconciliationSettings(progress_interval=0)
