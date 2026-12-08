from __future__ import annotations

from pathlib import Path

from scripts.migration.reconcile_option_stream_analytics import (
    _revision_set_differences,
    _uses_unified_silver,
)


def test_revision_set_parity_accepts_exact_silver_and_gold_sets() -> None:
    revisions = {"silver-1", "silver-2"}
    gold = {"silver-1", "silver-2"}

    result = _revision_set_differences(revisions, revisions, gold, gold)

    assert result == {
        "target_only_silver_revisions": [],
        "source_only_silver_revisions": [],
        "target_only_gold_revisions": [],
        "source_only_gold_revisions": [],
    }


def test_revision_set_parity_reports_unified_only_and_source_only_rows() -> None:
    result = _revision_set_differences(
        {"silver-source-only", "silver-common"},
        {"silver-target-only", "silver-common"},
        {"gold-source-only", "gold-common"},
        {"gold-target-only", "gold-common"},
    )

    assert result == {
        "target_only_silver_revisions": ["silver-target-only"],
        "source_only_silver_revisions": ["silver-source-only"],
        "target_only_gold_revisions": ["gold-target-only"],
        "source_only_gold_revisions": ["gold-source-only"],
    }



def test_unified_owner_can_be_the_option_stream_silver_source() -> None:
    owner = Path("data/medallion/medallion.duckdb")

    assert _uses_unified_silver(owner, owner)
    assert _uses_unified_silver(
        Path("data/medallion/../medallion/medallion.duckdb"), owner
    ) is True
    assert not _uses_unified_silver(
        Path("data/medallion/silver/option_stream.duckdb"), owner
    )
