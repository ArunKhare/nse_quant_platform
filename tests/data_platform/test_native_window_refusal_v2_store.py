"""Audited first-write persistence and exact recording checks for refusal v2."""

from datetime import UTC, datetime

import duckdb
import pytest

from nse_quant.data_platform import native_refusal_decision as common
from nse_quant.data_platform import native_window_refusal_v2_store as store


def request(**changes):
    values = dict(
        attempt_id="v2-store",
        publication_id="a" * 64,
        expected_publication_evidence_fingerprint="b" * 64,
        knowledge_cutoff=datetime(2026, 1, 1, tzinfo=UTC),
        economic_at=datetime(2026, 1, 1, tzinfo=UTC),
        reviewed_code_revision="c" * 40,
    )
    values.update(changes)
    return common.RefusalRequest(**values)


def test_v2_store_first_write_and_readonly_exact_recording(tmp_path):
    path = tmp_path / "window-refusal-v2.duckdb"
    target = duckdb.connect(str(path))
    store.initialize_window_refusal_v2_store(target)
    result = store.record_window_refusal_v2(
        None, target, request=request(), actor_id="operator"
    )
    assert result["status"] == "REFUSED_PRE_STRATEGY"
    assert result["decision_eligibility_asserted"] is False

    with pytest.raises(ValueError, match="FIRST_WRITE"):
        store.record_window_refusal_v2(
            None, target, request=request(), actor_id="operator"
        )

    target.close()
    readonly = duckdb.connect(str(path), read_only=True)
    recording = store.read_window_refusal_recording(
        readonly,
        decision_id=result["decision_id"],
        expected_recording_fingerprint=result["recording_fingerprint"],
    )
    assert recording.complete_original_refusal_replayed is True
    assert recording.decision_eligibility_asserted is False
    readonly.close()


def test_v2_store_revalidates_early_refusal_without_gold(tmp_path):
    path = tmp_path / "window-refusal-v2-revalidate.duckdb"
    target = duckdb.connect(str(path))
    store.initialize_window_refusal_v2_store(target)
    result = store.record_window_refusal_v2(
        None,
        target,
        request=request(kill_switch="UNKNOWN"),
        actor_id="operator",
    )
    target.close()

    readonly = duckdb.connect(str(path), read_only=True)
    checked = store.revalidate_window_refusal_v2(
        None,
        readonly,
        decision_id=result["decision_id"],
        expected_recording_fingerprint=result["recording_fingerprint"],
        actor_id="operator",
    )
    assert checked["status"] == "MATCHED_CURRENT_REFUSAL"
    assert checked["current_native_gold_checked"] is False
    assert checked["decision_eligibility_asserted"] is False
    readonly.close()
