import duckdb
import pytest

from nse_quant.data_platform.analytics_warmup import WarmupCheckpoint, WarmupRejected
from nse_quant.data_platform.analytics_warmup_store import (
    initialize_analytics_warmup_store,
    record_analytics_warmup_checkpoint,
    restore_analytics_warmup_checkpoint,
)
from nse_quant.data_platform.audit import AuditLedger


def checkpoint(*, evaluated_at: str = "2026-11-30T09:00:00+00:00") -> WarmupCheckpoint:
    return WarmupCheckpoint(
        checkpoint_version="analytics-warmup-checkpoint@1",
        policy_id="rv-intraday",
        policy_version="1.0.0",
        policy_sha256="a" * 64,
        analytics_family="realized_volatility",
        instrument="NSE:RELIANCE",
        timeframe="1m",
        expected_policy_sha256="a" * 64,
        expected_source_pins=("silver:revision:abc123",),
        state="READY",
        evaluated_at=evaluated_at,
        source_pins=("silver:revision:abc123",),
        evidence_sha256="b" * 64,
        reasons=("WARMUP_REQUIREMENTS_SATISFIED",),
        decision_eligible=False,
    )


@pytest.fixture
def connection(tmp_path):
    conn = duckdb.connect(str(tmp_path / "medallion.duckdb"))
    AuditLedger(conn).initialize()
    initialize_analytics_warmup_store(conn)
    yield conn
    conn.close()


def test_checkpoint_round_trip_is_durable_and_audited(connection) -> None:
    item = checkpoint()
    recorded = record_analytics_warmup_checkpoint(
        connection,
        checkpoint=item,
        expected_previous_checkpoint_sha256=None,
        actor_id="medallion_store_owner",
        code_revision="test-revision",
    )

    assert recorded["status"] == "recorded_analytics_warmup_checkpoint"
    assert recorded["decision_eligible"] is False
    restored = restore_analytics_warmup_checkpoint(
        connection,
        policy_id="rv-intraday",
        analytics_family="realized_volatility",
        instrument="NSE:RELIANCE",
        timeframe="1m",
        expected_policy_sha256="a" * 64,
        expected_source_pins=("silver:revision:abc123",),
    )
    assert restored == item

    # Reopen the same file to exercise process-restart reconstruction.
    path = connection.execute("PRAGMA database_list").fetchone()[2]
    connection.close()
    reopened = duckdb.connect(path)
    try:
        assert restore_analytics_warmup_checkpoint(
            reopened,
            policy_id="rv-intraday",
            analytics_family="realized_volatility",
            instrument="NSE:RELIANCE",
            timeframe="1m",
        expected_policy_sha256="a" * 64,
        expected_source_pins=("silver:revision:abc123",),
        ) == item
    finally:
        reopened.close()


def test_exact_retry_is_idempotent_and_audit_attempt_is_retained(connection) -> None:
    item = checkpoint()
    first = record_analytics_warmup_checkpoint(
        connection,
        checkpoint=item,
        expected_previous_checkpoint_sha256=None,
        actor_id="medallion_store_owner",
        code_revision="test-revision",
    )
    retry = record_analytics_warmup_checkpoint(
        connection,
        checkpoint=item,
        expected_previous_checkpoint_sha256=None,
        actor_id="medallion_store_owner",
        code_revision="test-revision",
    )

    assert first["checkpoint_sha256"] == retry["checkpoint_sha256"]
    assert retry["exact_retry"] is True
    assert connection.execute(
        'SELECT count(*) FROM "analytics_warmup"."checkpoints"'
    ).fetchone() == (1,)
    assert connection.execute(
        'SELECT count(*) FROM "analytics_warmup"."attempts"'
    ).fetchone() == (2,)


def test_checkpoint_head_compare_and_swap_rejects_stale_writer(connection) -> None:
    first = checkpoint()
    record_analytics_warmup_checkpoint(
        connection,
        checkpoint=first,
        expected_previous_checkpoint_sha256=None,
        actor_id="medallion_store_owner",
        code_revision="test-revision",
    )
    second = checkpoint(evaluated_at="2026-11-30T09:01:00+00:00")

    with pytest.raises(WarmupRejected, match="EXPECTED_HEAD_MISMATCH"):
        record_analytics_warmup_checkpoint(
            connection,
            checkpoint=second,
            expected_previous_checkpoint_sha256=None,
            actor_id="medallion_store_owner",
            code_revision="test-revision",
        )

    assert restore_analytics_warmup_checkpoint(
        connection,
        policy_id="rv-intraday",
        analytics_family="realized_volatility",
        instrument="NSE:RELIANCE",
        timeframe="1m",
        expected_policy_sha256="a" * 64,
        expected_source_pins=("silver:revision:abc123",),
    ) == first


def test_restore_rejects_tampered_checkpoint_payload(connection) -> None:
    item = checkpoint()
    record_analytics_warmup_checkpoint(
        connection,
        checkpoint=item,
        expected_previous_checkpoint_sha256=None,
        actor_id="medallion_store_owner",
        code_revision="test-revision",
    )
    connection.execute(
        'UPDATE "analytics_warmup"."checkpoints" SET checkpoint_json = ?',
        ['{"tampered":true}'],
    )

    with pytest.raises(WarmupRejected, match="CANONICAL_FORM_INVALID|HASH_MISMATCH"):
        restore_analytics_warmup_checkpoint(
            connection,
            policy_id="rv-intraday",
            analytics_family="realized_volatility",
            instrument="NSE:RELIANCE",
            timeframe="1m",
        expected_policy_sha256="a" * 64,
        expected_source_pins=("silver:revision:abc123",),
        )


def test_store_rejects_decision_eligibility(connection) -> None:
    item = checkpoint()
    invalid = WarmupCheckpoint(
        **{**item.__dict__, "decision_eligible": True}
    )
    with pytest.raises(WarmupRejected, match="ELIGIBILITY_MUST_REMAIN_FALSE"):
        record_analytics_warmup_checkpoint(
            connection,
            checkpoint=invalid,
            expected_previous_checkpoint_sha256=None,
            actor_id="medallion_store_owner",
            code_revision="test-revision",
        )
