from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from nse_quant.core.settings import MedallionReconciliationSettings, load_settings


def test_reconciliation_settings_load_from_governed_yaml(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # Keep this YAML contract test independent of developer-specific env/.env
    # overrides; those are intentionally allowed to supersede governed YAML.
    monkeypatch.delenv("MEDALLION__RECONCILIATION__DUCKDB_MEMORY_LIMIT", raising=False)
    monkeypatch.setenv("DECISION_EVENT_TRANSPORT__ENABLED", "false")
    settings_path = Path("config/settings.yaml").resolve()
    monkeypatch.chdir(tmp_path)
    configured = load_settings(settings_path).medallion.reconciliation

    assert configured.duckdb_threads == 4
    assert configured.duckdb_memory_limit == "2GB"
    assert configured.workers == 1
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


@pytest.mark.parametrize("workers", [0, 9, True, 3.0])
def test_reconciliation_workers_are_strictly_bounded(workers: object) -> None:
    with pytest.raises(ValidationError):
        MedallionReconciliationSettings(workers=workers)


def test_reconciliation_workers_must_fit_total_resource_budgets() -> None:
    with pytest.raises(ValidationError, match="must not exceed duckdb_threads"):
        MedallionReconciliationSettings(duckdb_threads=2, workers=3)
    with pytest.raises(ValidationError, match="at least 256MB per worker"):
        MedallionReconciliationSettings(duckdb_memory_limit="512MB", workers=3)
