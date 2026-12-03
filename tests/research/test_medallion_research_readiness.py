"""Tests for the read-only Medallion research preflight."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any, cast

import duckdb
import pytest

from nse_quant.core.settings import Settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import (
    medallion_evidence_registry,
    medallion_har_rv_gold,
    medallion_india_vix_history,
    medallion_multi_timeframe_gold,
    medallion_regime_assembler,
    medallion_regime_gold,
    medallion_spot_features_gold,
)
from nse_quant.research.institutional_regime_v5 import DailyValue, PriceDiagnostics
from nse_quant.research.medallion_research_readiness import (
    _institutional_regime_source_replay,
    _research_gate_audit,
    build_research_preflight_report,
)

START = date(2026, 12, 1)
END = date(2026, 12, 2)
AS_OF = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)


def _settings() -> Settings:
    return Settings(
        strategies={
            "iron_condor_monitor": {
                "enabled": True,
                "strategy_type": "iron_condor",
                "underlyings": ["NIFTY"],
            }
        }
    )


def _connection(*, omit_last_candle: bool = False, second_token: bool = False) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA silver")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute("""
        CREATE TABLE silver.market_candles_1m (
            source_observation_id VARCHAR, revision_id VARCHAR, job_id VARCHAR,
            symbol VARCHAR, instrument_token BIGINT, source VARCHAR,
            origin_kind VARCHAR, "interval" VARCHAR, candle_ts TIMESTAMPTZ,
            recorded_at TIMESTAMPTZ, publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN
        )
    """)
    conn.execute(
        "CREATE TABLE medallion_audit.jobs \
                 (job_id VARCHAR,command_name VARCHAR,parent_job_id VARCHAR,config_hash VARCHAR)"
    )
    conn.execute("CREATE TABLE medallion_audit.job_events (job_id VARCHAR,event_index INTEGER,state VARCHAR)")
    conn.executemany(
        "INSERT INTO medallion_audit.jobs (job_id,command_name,parent_job_id) VALUES (?,?,?)",
        [
            ("ingest-1", "medallion.ingest_kite_session@1", None),
            ("normalize-1", "medallion.normalize_historical_candles_1m@1", "ingest-1"),
        ],
    )
    conn.executemany(
        "INSERT INTO medallion_audit.job_events VALUES (?,?,?)",
        [
            ("ingest-1", 1, "PLANNED"),
            ("ingest-1", 2, "RUNNING"),
            ("ingest-1", 3, "SUCCEEDED"),
            ("normalize-1", 1, "PLANNED"),
            ("normalize-1", 2, "RUNNING"),
            ("normalize-1", 3, "SUCCEEDED"),
        ],
    )
    sessions = NSETradingCalendar().sessions_between(START, END)
    rows = []
    index = 0
    tokens = [256265, 999999] if second_token else [256265]
    for token in tokens:
        for session in sessions:
            stamp, closed = session.opens_at.astimezone(UTC), session.closes_at.astimezone(UTC)
            while stamp < closed:
                if (
                    omit_last_candle
                    and token == 256265
                    and session.session_date == END
                    and stamp == closed - timedelta(minutes=1)
                ):
                    stamp += timedelta(minutes=1)
                    continue
                index += 1
                rows.append(
                    (
                        f"observation-{token}-{index}",
                        f"{index:064x}",
                        "normalize-1",
                        "NIFTY",
                        token,
                        "kite_rest_historical",
                        "historical_import",
                        "1m",
                        stamp,
                        AS_OF,
                        False,
                        False,
                    )
                )
                stamp += timedelta(minutes=1)
    conn.executemany("INSERT INTO silver.market_candles_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    return conn


def _report(conn: duckdb.DuckDBPyConnection, *, instrument_token: int | None = None) -> dict[str, Any]:
    return build_research_preflight_report(
        conn,
        settings=_settings(),
        strategy_id="iron_condor_monitor",
        underlying="NIFTY",
        start_date=START,
        end_date=END,
        instrument_token=instrument_token,
        as_of=AS_OF,
    )


def test_option_chain_source_absence_is_reported_without_inventing_coverage() -> None:
    conn = _connection()
    try:
        report = _report(conn)
        coverage = report["historical_option_chain_coverage"]
        assert coverage["source_available"] is False
        assert coverage["all_observed_snapshots_replay_verified"] is False
        assert coverage["capture_completeness_asserted"] is False
        assert "silver.native_option_chain_snapshots" in coverage["missing_tables"]
        assert "NO_NATIVE_OPTION_CHAIN_OBSERVATIONS" not in coverage["reason"]
    finally:
        conn.close()


def test_native_iv30_source_absence_is_reported_without_claiming_coverage() -> None:
    conn = _connection()
    try:
        before = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        coverage = _report(conn)["historical_native_iv30_coverage"]
        after = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        assert before == after
        assert coverage["source_available"] is False
        assert coverage["all_observed_surfaces_replay_verified"] is False
        assert coverage["surface_completeness_asserted"] is False
        assert "silver.s2_surface_variants" in coverage["missing_tables"]
        assert "NO_NATIVE_IV30_SURFACE_OBSERVATIONS" not in coverage["reason"]
    finally:
        conn.close()


def test_native_iv30_bronze_schema_mismatch_fails_closed() -> None:
    conn = _connection()
    try:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE TABLE bronze.event_variants (placeholder INTEGER)")
        conn.execute("CREATE TABLE bronze.ingest_batches (placeholder INTEGER)")
        conn.execute("CREATE TABLE bronze.input_artifacts (placeholder INTEGER)")
        conn.execute("CREATE TABLE silver.s2_surface_variants (scope VARCHAR)")
        conn.execute("CREATE TABLE medallion_audit.capture_session_receipts (placeholder INTEGER)")
        coverage = _report(conn)["historical_native_iv30_coverage"]
        assert coverage["source_available"] is True
        assert coverage["schema_compatible"] is False
        assert coverage["all_observed_surfaces_replay_verified"] is False
        assert coverage["reason"] == "NATIVE_IV30_BRONZE_OR_AUDIT_SCHEMA_MISMATCH"
    finally:
        conn.close()


def test_complete_session_grid_is_measured_but_never_grants_readiness() -> None:
    conn = _connection()
    try:
        before = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        report = _report(conn)
        after = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        coverage = report["historical_canonical_1m_coverage"]
        assert before == after
        assert coverage["complete_for_requested_window"] is True
        assert coverage["complete_session_count"] == 2
        assert report["report_version"] == "medallion-research-preflight@8"
        gate_audit = report["research_gate_audit"]
        assert gate_audit["oos_feasibility"]["assessment"] == "not_assessed"
        assert gate_audit["oos_feasibility"]["complete_canonical_sessions_observed"] == 2
        assert gate_audit["transaction_cost_model"]["assessment"] == "source_contract_audit_only"
        assert gate_audit["decision_file_evidence"]["assessment"] == "partial_or_failed"
        assert report["strategy_profile"]["profile_found"] is True
        assert report["strategy_profile"]["immutable_strategy_approval_verified"] is False
        assert report["experiment_definition"]["immutable_definition_verified"] is False
        assert report["research_execution_permitted"] is False
        assert report["backtest_execution_attempted"] is False
        assert report["decision_eligibility_asserted"] is False
        assert report["execution_authorized"] is False

        conn.execute(
            "UPDATE medallion_audit.jobs SET config_hash=? WHERE job_id='spot-gold-job'",
            ["0" * 64],
        )
        audit_failed_report = _report(conn)
        assert audit_failed_report["historical_spot_features_coverage"]["all_observed_builds_replay_verified"] is False
        assert (
            audit_failed_report["historical_multi_timeframe_coverage"]["all_observed_builds_replay_verified"]
            == report["historical_multi_timeframe_coverage"]["all_observed_builds_replay_verified"]
        )
        assert (
            audit_failed_report["historical_har_rv_coverage"]["all_observed_builds_replay_verified"]
            == report["historical_har_rv_coverage"]["all_observed_builds_replay_verified"]
        )

        conn.execute(
            "UPDATE medallion_audit.jobs SET config_hash=? WHERE job_id='spot-gold-job'",
            ["d" * 64],
        )
        conn.execute(
            "UPDATE medallion_audit.job_events SET state='FAILED' WHERE job_id='normalize-1' AND event_index=3"
        )
        failed_report = _report(conn)
        failed_candle_coverage = failed_report["historical_canonical_1m_coverage"]
        assert failed_candle_coverage["verified_candle_count"] == 0
        assert "NO_SUCCESSFUL_AUDITED_NORMALIZATION_OBSERVATIONS" in failed_candle_coverage["reason"]
        for key in (
            "historical_spot_features_coverage",
            "historical_multi_timeframe_coverage",
            "historical_har_rv_coverage",
        ):
            coverage = failed_report[key]
            assert coverage["source_available"] is False
            assert coverage["reason"] == "FEATURE_GOLD_TABLE_NOT_PRESENT"
    finally:
        conn.close()


def test_missing_minute_is_reported_against_governed_session_grid() -> None:
    conn = _connection(omit_last_candle=True)
    try:
        coverage = _report(conn)["historical_canonical_1m_coverage"]
        assert coverage["complete_for_requested_window"] is False
        assert coverage["incomplete_session_count"] == 1
        assert coverage["sessions"][1]["missing_candles"] == 1
        assert "ONE_OR_MORE_GOVERNED_SESSIONS" in coverage["reason"]
    finally:
        conn.close()


def test_ambiguous_instrument_tokens_fail_closed() -> None:
    conn = _connection(second_token=True)
    try:
        coverage = _report(conn)["historical_canonical_1m_coverage"]
        assert coverage["complete_for_requested_window"] is False
        assert coverage["reason"] == "INSTRUMENT_TOKEN_AMBIGUOUS_SUPPLY_EXPLICIT_TOKEN"
        assert coverage["instrument_tokens"] == [256265, 999999]
    finally:
        conn.close()


def test_explicit_instrument_token_without_matching_source_rows_is_reported() -> None:
    conn = _connection()
    try:
        coverage = _report(conn, instrument_token=123456)["historical_canonical_1m_coverage"]
        assert coverage["complete_for_requested_window"] is False
        assert coverage["reason"] == "EXPLICIT_INSTRUMENT_TOKEN_HAS_NO_SOURCE_OBSERVATIONS"
    finally:
        conn.close()


def test_failed_normalization_lineage_is_not_counted_as_verified_history() -> None:
    conn = _connection()
    try:
        conn.execute(
            "UPDATE medallion_audit.job_events \
                     SET state='FAILED' WHERE job_id='normalize-1' AND event_index=3"
        )
        coverage = _report(conn)["historical_canonical_1m_coverage"]
        assert coverage["verified_candle_count"] == 0
        assert "NO_SUCCESSFUL_AUDITED_NORMALIZATION_OBSERVATIONS" in coverage["reason"]
    finally:
        conn.close()


def test_invalid_scope_and_naive_as_of_are_rejected() -> None:
    conn = _connection()
    try:
        with pytest.raises(ValueError, match="underlying_must_be_canonical"):
            build_research_preflight_report(
                conn,
                settings=_settings(),
                strategy_id="iron_condor_monitor",
                underlying="Nifty",
                start_date=START,
                end_date=END,
                as_of=AS_OF,
            )
        with pytest.raises(ValueError, match="as_of_must_be_timezone_aware"):
            build_research_preflight_report(
                conn,
                settings=_settings(),
                strategy_id="iron_condor_monitor",
                underlying="NIFTY",
                start_date=START,
                end_date=END,
                as_of=datetime(2026, 12, 3),
            )
    finally:
        conn.close()


def test_gold_replay_builders_skip_schema_initialization_in_read_only_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _connection()
    for column, sql_type in (
        ("payload_hash", "VARCHAR"),
        ("capture_event_id", "VARCHAR"),
        ("envelope_hash", "VARCHAR"),
        ("capture_session_id", "VARCHAR"),
        ("source_record_id", "VARCHAR"),
        ("received_at", "TIMESTAMPTZ"),
        ("source_payload", "BLOB"),
        ("open", "DOUBLE"),
        ("high", "DOUBLE"),
        ("low", "DOUBLE"),
        ("close", "DOUBLE"),
        ("volume", "BIGINT"),
    ):
        conn.execute(f"ALTER TABLE silver.market_candles_1m ADD COLUMN {column} {sql_type}")

    def reject_schema_initialization(_conn: Any) -> None:
        pytest.fail("read-only replay must not initialize Gold schemas")

    monkeypatch.setattr(
        medallion_spot_features_gold,
        "initialize_spot_features_gold",
        reject_schema_initialization,
    )
    monkeypatch.setattr(
        medallion_multi_timeframe_gold,
        "initialize_multi_timeframe_gold",
        reject_schema_initialization,
    )
    monkeypatch.setattr(
        medallion_har_rv_gold,
        "initialize_har_rv_gold",
        reject_schema_initialization,
    )
    # These rows predate the exact source-payload/lineage contract. Keep this test
    # focused on read-only schema behavior by presenting an empty Silver source.
    conn.execute("DELETE FROM silver.market_candles_1m")
    calendar = NSETradingCalendar()
    try:
        spot = medallion_spot_features_gold.publish_spot_features_gold(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            as_of=AS_OF,
            evaluated_at=AS_OF,
            calendar=calendar,
            actor_id="test",
            code_revision="test",
            _persist=False,
        )
        mtf = medallion_multi_timeframe_gold.publish_multi_timeframe_gold(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            timeframes=("1m",),
            as_of=AS_OF,
            evaluated_at=AS_OF,
            calendar=calendar,
            actor_id="test",
            code_revision="test",
            _persist=False,
        )
        har = medallion_har_rv_gold.publish_har_rv_gold(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            as_of=AS_OF,
            evaluated_at=AS_OF,
            calendar=calendar,
            actor_id="test",
            code_revision="test",
            _persist=False,
        )
        assert spot["status"] == "INCOMPLETE_SOURCE_COVERAGE"
        assert mtf["status"] == "WARMING"
        assert str(har["status"]) in {"WARMING", "INCOMPLETE_SOURCE_COVERAGE"}
        schemas = {
            str(row[0]) for row in conn.execute("SELECT schema_name FROM information_schema.schemata").fetchall()
        }
        assert "gold" not in schemas
    finally:
        conn.close()


def test_spot_mtf_har_source_absence_is_reported_without_schema_mutation() -> None:
    conn = _connection()
    try:
        before = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        report = _report(conn)
        after = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        assert before == after
        for key, table in (
            ("historical_spot_features_coverage", "gold.spot_feature_builds"),
            ("historical_multi_timeframe_coverage", "gold.multi_timeframe_builds"),
            ("historical_har_rv_coverage", "gold.har_rv_builds_v2"),
        ):
            coverage = report[key]
            assert coverage["source_available"] is False
            assert coverage["all_observed_builds_replay_verified"] is False
            assert coverage["source_completeness_asserted"] is False
            assert table in coverage["missing_tables"]
    finally:
        conn.close()


def test_spot_mtf_har_gold_builds_verify_audit_and_exact_replay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _connection()
    calendar = NSETradingCalendar()
    session = calendar.sessions_between(START, END)[-1]
    market = session.closes_at.astimezone(UTC)
    as_of = AS_OF - timedelta(minutes=90)
    knowledge = AS_OF - timedelta(minutes=105)
    evaluated = AS_OF - timedelta(minutes=60)
    published = AS_OF - timedelta(minutes=30)
    created = AS_OF - timedelta(minutes=55)
    planned = AS_OF - timedelta(minutes=54)
    running = AS_OF - timedelta(minutes=53)

    conn.execute("CREATE SCHEMA gold")
    for column, sql_type in (
        ("payload_hash", "VARCHAR"),
        ("capture_event_id", "VARCHAR"),
        ("envelope_hash", "VARCHAR"),
        ("capture_session_id", "VARCHAR"),
        ("source_record_id", "VARCHAR"),
        ("received_at", "TIMESTAMPTZ"),
        ("source_payload", "BLOB"),
        ("open", "DOUBLE"),
        ("high", "DOUBLE"),
        ("low", "DOUBLE"),
        ("close", "DOUBLE"),
        ("volume", "BIGINT"),
    ):
        conn.execute(f"ALTER TABLE silver.market_candles_1m ADD COLUMN {column} {sql_type}")
    conn.execute("ALTER TABLE medallion_audit.jobs ADD COLUMN actor_id VARCHAR")
    conn.execute("ALTER TABLE medallion_audit.jobs ADD COLUMN scope_ref VARCHAR")
    conn.execute("ALTER TABLE medallion_audit.jobs ADD COLUMN code_revision VARCHAR")
    conn.execute("ALTER TABLE medallion_audit.jobs ADD COLUMN created_at TIMESTAMPTZ")
    conn.execute("ALTER TABLE medallion_audit.job_events ADD COLUMN recorded_at TIMESTAMPTZ")
    conn.execute("ALTER TABLE medallion_audit.job_events ADD COLUMN reason_code VARCHAR")

    conn.execute("""
        CREATE TABLE gold.spot_feature_builds (
            build_id VARCHAR, version VARCHAR, symbol VARCHAR, instrument_token BIGINT,
            session_date DATE, market_as_of TIMESTAMPTZ, as_of TIMESTAMPTZ,
            evaluated_at TIMESTAMPTZ, source_manifest_sha256 VARCHAR, source_pins BLOB,
            payload BLOB, payload_sha256 VARCHAR, source_row_count BIGINT,
            daily_session_count BIGINT, job_id VARCHAR, published_at TIMESTAMPTZ,
            decision_eligibility_asserted BOOLEAN
        )
    """)
    conn.execute("""
        CREATE TABLE gold.multi_timeframe_builds (
            build_id VARCHAR, version VARCHAR, symbol VARCHAR, instrument_token BIGINT,
            timeframes VARCHAR, market_as_of TIMESTAMPTZ, as_of TIMESTAMPTZ,
            knowledge_cutoff TIMESTAMPTZ, evaluated_at TIMESTAMPTZ,
            source_manifest_sha256 VARCHAR, source_pins BLOB, payload BLOB,
            payload_sha256 VARCHAR, source_row_count BIGINT, job_id VARCHAR,
            published_at TIMESTAMPTZ, decision_eligibility_asserted BOOLEAN
        )
    """)
    conn.execute("""
        CREATE TABLE gold.har_rv_builds_v2 (
            build_id VARCHAR, version VARCHAR, symbol VARCHAR, instrument_token BIGINT,
            market_as_of TIMESTAMPTZ, as_of TIMESTAMPTZ, knowledge_cutoff TIMESTAMPTZ,
            evaluated_at TIMESTAMPTZ, source_manifest_sha256 VARCHAR, source_pins BLOB,
            payload BLOB, payload_sha256 VARCHAR, source_row_count BIGINT,
            daily_observation_count BIGINT, complete_session_count BIGINT,
            job_id VARCHAR, published_at TIMESTAMPTZ, decision_eligibility_asserted BOOLEAN
        )
    """)

    specs: list[dict[str, Any]] = [
        {
            "family": "spot_features",
            "table": "gold.spot_feature_builds",
            "build_id": "a" * 64,
            "manifest": "d" * 64,
            "payload_sha": "e" * 64,
            "job_id": "spot-gold-job",
            "command": medallion_spot_features_gold.COMMAND,
            "scope": f"NSE:NIFTY:{session.session_date.isoformat()}",
        },
        {
            "family": "multi_timeframe",
            "table": "gold.multi_timeframe_builds",
            "build_id": "b" * 64,
            "manifest": "f" * 64,
            "payload_sha": "1" * 64,
            "job_id": "mtf-gold-job",
            "command": medallion_multi_timeframe_gold.COMMAND,
            "scope": f"NSE:NIFTY:1m,15m,60m:{market.isoformat()}",
        },
        {
            "family": "har_rv",
            "table": "gold.har_rv_builds_v2",
            "build_id": "c" * 64,
            "manifest": "2" * 64,
            "payload_sha": "3" * 64,
            "job_id": "har-gold-job",
            "command": medallion_har_rv_gold.COMMAND,
            "scope": f"NSE:NIFTY:{market.isoformat()}",
        },
    ]
    readers: dict[str, Any] = {}
    replayers: dict[str, Any] = {}
    for item in specs:
        item["stored"] = {
            "build_id": item["build_id"],
            "job_id": item["job_id"],
            "source_manifest_sha256": item["manifest"],
            "payload_sha256": item["payload_sha"],
            "decision_eligibility_asserted": False,
            "market_as_of": market,
            "as_of": as_of,
            "evaluated_at": evaluated,
            "knowledge_cutoff": knowledge,
            "source_row_count": 1,
            "source_pins": [
                [
                    "1" * 64,
                    "2" * 64,
                    "3" * 64,
                    "4" * 64,
                    "5" * 64,
                    "capture-session",
                    "source-record",
                    market.isoformat(),
                    AS_OF.isoformat(),
                    AS_OF.isoformat(),
                    "normalize-1",
                ]
            ],
        }
        conn.execute(
            """
            INSERT INTO medallion_audit.jobs
            (job_id,command_name,parent_job_id,actor_id,scope_ref,code_revision,config_hash,created_at)
            VALUES (?,?,NULL,?,?,?,?,?)
            """,
            [
                item["job_id"],
                item["command"],
                "test-actor",
                item["scope"],
                "test-revision",
                item["manifest"],
                created,
            ],
        )
        conn.executemany(
            """
            INSERT INTO medallion_audit.job_events
            (job_id,event_index,state,recorded_at,reason_code) VALUES (?,?,?,?,NULL)
            """,
            [
                (item["job_id"], 1, "PLANNED", planned),
                (item["job_id"], 2, "RUNNING", running),
                (item["job_id"], 3, "SUCCEEDED", published + timedelta(seconds=1)),
            ],
        )
        if item["family"] == "spot_features":
            conn.execute(
                """
                INSERT INTO gold.spot_feature_builds
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)
                """,
                [
                    item["build_id"],
                    medallion_spot_features_gold.VERSION,
                    "NIFTY",
                    256265,
                    session.session_date,
                    market,
                    as_of,
                    evaluated,
                    item["manifest"],
                    b"[]",
                    b"{}",
                    item["payload_sha"],
                    1,
                    50,
                    item["job_id"],
                    published,
                ],
            )
        elif item["family"] == "multi_timeframe":
            conn.execute(
                """
                INSERT INTO gold.multi_timeframe_builds
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)
                """,
                [
                    item["build_id"],
                    medallion_multi_timeframe_gold.VERSION,
                    "NIFTY",
                    256265,
                    "1m,15m,60m",
                    market,
                    as_of,
                    knowledge,
                    evaluated,
                    item["manifest"],
                    b"[]",
                    b"{}",
                    item["payload_sha"],
                    1,
                    item["job_id"],
                    published,
                ],
            )
        else:
            conn.execute(
                """
                INSERT INTO gold.har_rv_builds_v2
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)
                """,
                [
                    item["build_id"],
                    medallion_har_rv_gold.VERSION,
                    "NIFTY",
                    256265,
                    market,
                    as_of,
                    knowledge,
                    evaluated,
                    item["manifest"],
                    b"[]",
                    b"{}",
                    item["payload_sha"],
                    1,
                    1,
                    2,
                    item["job_id"],
                    published,
                ],
            )
        readers[item["family"]] = lambda _conn, build_id, stored=item["stored"]: stored
        replayers[item["family"]] = lambda _conn, build_id, item=item, **_kwargs: {
            "status": "REPLAYED",
            "build_id": build_id,
            "payload_sha256": item["payload_sha"],
            "source_manifest_sha256": item["manifest"],
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(medallion_spot_features_gold, "read_spot_features_gold", readers["spot_features"])
    monkeypatch.setattr(medallion_spot_features_gold, "replay_spot_features_gold", replayers["spot_features"])
    monkeypatch.setattr(medallion_multi_timeframe_gold, "read_multi_timeframe_gold", readers["multi_timeframe"])
    monkeypatch.setattr(medallion_multi_timeframe_gold, "replay_multi_timeframe_gold", replayers["multi_timeframe"])
    monkeypatch.setattr(medallion_har_rv_gold, "read_har_rv_gold", readers["har_rv"])
    monkeypatch.setattr(medallion_har_rv_gold, "replay_har_rv_gold", replayers["har_rv"])

    try:
        report = _report(conn)
        for key in (
            "historical_spot_features_coverage",
            "historical_multi_timeframe_coverage",
            "historical_har_rv_coverage",
        ):
            coverage = report[key]
            assert coverage["all_observed_builds_replay_verified"] is True
            assert coverage["observed_build_count"] == 1
            assert coverage["verified_build_count"] == 1
            assert coverage["failed_build_count"] == 0
            assert coverage["source_completeness_asserted"] is False
            assert coverage["missing_sessions_are_diagnostic_only"] is True
        assert report["research_execution_permitted"] is False
        assert report["backtest_execution_attempted"] is False
        assert report["decision_eligibility_asserted"] is False
        assert report["execution_authorized"] is False
    finally:
        conn.close()


def test_institutional_regime_source_absence_is_reported_without_schema_mutation() -> None:
    conn = _connection()
    try:
        before = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        coverage = _report(conn)["historical_institutional_regime_coverage"]
        after = conn.execute("SELECT table_schema,table_name FROM information_schema.tables ORDER BY 1,2").fetchall()
        assert before == after
        assert coverage["source_available"] is False
        assert coverage["all_observed_builds_replay_verified"] is False
        assert coverage["source_completeness_asserted"] is False
        assert "gold.institutional_regime_builds" in coverage["missing_tables"]
        assert "NO_INSTITUTIONAL_REGIME_GOLD_BUILDS" not in coverage["reason"]
    finally:
        conn.close()


def test_institutional_regime_build_replay_compares_all_four_source_pins(monkeypatch: pytest.MonkeyPatch) -> None:
    cutoff = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
    surface_time = cutoff - timedelta(seconds=30)
    file_sha = "b" * 64
    daily_sha = "c" * 64
    rr25_rows = [
        {
            "session": (date(2026, 9, 1) + timedelta(days=index)).isoformat(),
            "surface_time": surface_time.isoformat(),
            "observation_id": f"surface-{index}",
            "sha256": f"{index + 1:064x}",
            "rr25": -0.04 + index * 0.0001,
        }
        for index in range(40)
    ]
    vix_rows = [
        {
            "trade_date": date(2026, 7, 1) + timedelta(days=index),
            "close": 0.12 + index * 0.0001,
            "source_file_sha256": file_sha,
        }
        for index in range(121)
    ]
    previous = PriceDiagnostics(date(2026, 11, 30), 18, 0.2, 65, 80, 45, 0.6, 1, 0.5, 2)
    latest = PriceDiagnostics(date(2026, 12, 2), 20, 0.25, 62, 82, 48, 0.65, 1.2, 0.6, 2.2)
    surface = {
        "sha256": "a" * 64,
        "surface_time": surface_time,
        "result": {
            "iv30": {"iv": 0.20},
            "iv90": {"iv": 0.23},
            "rr25": -0.035,
        },
    }
    rr25_history = tuple(
        DailyValue(
            date.fromisoformat(cast(str, row["session"])),
            cast(float, row["rr25"]),
            "surface_rr25",
        )
        for row in rr25_rows
    )
    expected_inputs = medallion_regime_gold._plain(
        {
            "as_of": cutoff,
            "surface_time": surface_time,
            "iv30": 0.20,
            "iv90": 0.23,
            "iv30_source": "internal_cm",
            "eod_iv_close": DailyValue(
                cast(date, vix_rows[-1]["trade_date"]),
                cast(float, vix_rows[-1]["close"]),
                "india_vix_eod",
            ),
            "eod_iv_history": tuple(
                DailyValue(
                    cast(date, row["trade_date"]),
                    cast(float, row["close"]),
                    "india_vix_eod",
                )
                for row in vix_rows[:-1]
            ),
            "rr25": -0.035,
            "rr25_source": "surface_rr25",
            "rr25_history": rr25_history,
            "previous_close": previous,
            "latest_close": latest,
        }
    )
    expected_pins = {
        "native_surface_recording": surface["sha256"],
        "india_vix_history_file": file_sha,
        "daily_candle_manifest": daily_sha,
        "rr25_history_manifest": medallion_regime_assembler._sha(rr25_rows),
    }
    monkeypatch.setattr(
        medallion_regime_gold,
        "read",
        lambda _conn, **_kwargs: {"payload": {"source_pins": expected_pins, "classifier_inputs": expected_inputs}},
    )
    monkeypatch.setattr(medallion_regime_gold, "replay", lambda _conn, **_kwargs: {"status": "REPLAYED"})
    monkeypatch.setattr(
        medallion_regime_assembler,
        "_surface_records",
        lambda _conn, **_kwargs: (surface, rr25_rows),
    )
    monkeypatch.setattr(
        medallion_regime_assembler,
        "_daily_bars",
        lambda _conn, **_kwargs: ([object()] * 268, daily_sha),
    )
    monkeypatch.setattr(
        medallion_regime_assembler,
        "_price_diagnostics",
        lambda _bars: (previous, latest),
    )
    monkeypatch.setattr(
        medallion_india_vix_history,
        "read_eod_history",
        lambda _conn, **_kwargs: tuple(vix_rows),
    )
    verified_vix: list[str] = []
    monkeypatch.setattr(
        "nse_quant.research.medallion_research_readiness._verify_india_vix_file_source",
        lambda _conn, *, rows, file_sha256: verified_vix.append(file_sha256),
    )

    result = _institutional_regime_source_replay(
        object(),
        underlying="NIFTY",
        build_id="d" * 64,
        calendar=NSETradingCalendar(),
        vix_verified_cache=set(),
    )

    assert result["gold_replay_verified"] is True
    assert result["source_pins_verified"] is True
    assert result["rr25_history_session_count"] == 40
    assert result["india_vix_history_session_count"] == 121
    assert result["daily_bar_session_count"] == 268
    assert verified_vix == [file_sha]


def test_research_gate_audit_keeps_unverified_gates_explicit_and_read_only() -> None:
    audit = _research_gate_audit(
        strategy_profile={
            "profile_found": True,
            "enabled": True,
            "underlying_applicable": True,
            "immutable_strategy_approval_verified": False,
        },
        experiment_definition={
            "immutable_definition_verified": False,
            "reason": "EXISTING_REGISTRY_IS_COMPLETED_RUN_INDEX_ONLY",
        },
        candle_coverage={
            "sessions": [
                {"session": "2026-12-01", "complete": True},
                {"session": "2026-12-02", "complete": False},
                {"session": "2026-12-03", "complete": True},
            ]
        },
        decision_store={"assessment": "not_supplied"},
        backtest_artifacts={"assessment": "not_supplied"},
    )

    assert audit["strategy_governance"]["immutable_approval_verified"] is False
    assert audit["experiment_governance"]["immutable_definition_verified"] is False
    assert audit["oos_feasibility"]["assessment"] == "not_assessed"
    assert audit["oos_feasibility"]["complete_canonical_sessions_observed"] == 2
    assert audit["oos_feasibility"]["complete_session_segments"] == [
        {"first_session": "2026-12-01", "last_session": "2026-12-01", "session_count": 1},
        {"first_session": "2026-12-03", "last_session": "2026-12-03", "session_count": 1},
    ]
    assert audit["oos_feasibility"]["minimum_history_or_sample_threshold_inferred"] is False
    costs = audit["transaction_cost_model"]
    assert costs["assessment"] == "source_contract_audit_only"
    assert costs["modern_backtest_engine"]["slippage_pct_default"] == 0.0005
    assert costs["modern_backtest_engine"]["brokerage_or_exchange_fees_in_pnl"] is False
    assert costs["legacy_iron_condor_backtester"]["slippage_per_leg_default"] == 0.50
    assert costs["legacy_iron_condor_backtester"]["brokerage_per_lot_default"] == 20.0
    assert costs["effective_dated_schedule_verified"] is False
    assert costs["missing_costs_defaulted_to_zero"] is False
    decision_files = audit["decision_file_evidence"]
    assert decision_files["assessment"] == "partial_or_failed"
    assert decision_files["decision_store"]["assessment"] == "not_supplied"
    assert decision_files["backtest_artifacts"]["assessment"] == "not_supplied"
    assert audit["research_execution_permitted"] is False
    assert audit["backtest_execution_attempted"] is False
    assert audit["decision_eligibility_asserted"] is False
    assert audit["execution_authorized"] is False


def test_research_gate_audit_assesses_explicit_fold_geometry_without_running_backtest() -> None:
    sessions = [
        {"session": (date(2026, 1, 1) + timedelta(days=index)).isoformat(), "complete": True}
        for index in range(423)
    ]
    audit = _research_gate_audit(
        strategy_profile={"immutable_strategy_approval_verified": False},
        experiment_definition={
            "definition_identity_verified": True,
            "immutable_definition_verified": False,
            "definition": {
                "folds": "expanding",
                "train_sessions": 360,
                "test_sessions": 63,
            },
        },
        candle_coverage={"sessions": sessions},
        decision_store={"assessment": "not_supplied"},
        backtest_artifacts={"assessment": "not_supplied"},
    )

    oos = audit["oos_feasibility"]
    assert oos["assessment"] == "assessed"
    assert oos["fold_geometry_assessed"] is True
    assert oos["fold_geometry_supported"] is True
    assert oos["supported_fold_count"] == 1
    assert oos["experiment_definition_identity_verified"] is True
    assert oos["experiment_definition_approved"] is False
    assert oos["backtest_executed"] is False
    assert oos["minimum_history_or_sample_threshold_inferred"] is False
    assert audit["research_execution_permitted"] is False
    assert audit["decision_eligibility_asserted"] is False
    assert audit["execution_authorized"] is False


def test_research_gate_audit_does_not_infer_missing_fold_parameters() -> None:
    audit = _research_gate_audit(
        strategy_profile={"immutable_strategy_approval_verified": False},
        experiment_definition={
            "definition_identity_verified": True,
            "immutable_definition_verified": False,
            "definition": {"folds": "expanding", "train_sessions": 360},
        },
        candle_coverage={
            "sessions": [
                {"session": (date(2026, 1, 1) + timedelta(days=index)).isoformat(), "complete": True}
                for index in range(500)
            ]
        },
        decision_store={"assessment": "not_supplied"},
        backtest_artifacts={"assessment": "not_supplied"},
    )

    assert audit["oos_feasibility"]["assessment"] == "not_assessed"
    assert audit["oos_feasibility"]["reason"] == "test_sessions_must_be_positive_integer"
    assert audit["oos_feasibility"]["minimum_history_or_sample_threshold_inferred"] is False


def test_research_preflight_resolves_immutable_strategy_and_experiment_approvals() -> None:
    conn = _connection()
    try:
        profile = _settings().get_strategy_profile("iron_condor_monitor")
        strategy = medallion_evidence_registry.persist_strategy_version(
            conn,
            strategy_id="iron_condor_monitor",
            strategy_config=profile.model_dump(mode="json"),
        )
        strategy_approval = medallion_evidence_registry.record_research_approval(
            conn,
            artifact_type="STRATEGY_VERSION",
            artifact_id=strategy["strategy_version_id"],
            decision="APPROVED",
            approver="platform-owner",
            rationale="Reviewed the exact configured strategy version for research use.",
            decided_at=datetime(2026, 12, 3, 10, 0, tzinfo=UTC),
        )
        experiment = medallion_evidence_registry.persist_experiment_definition(
            conn,
            experiment_id="walk-forward-v1",
            strategy_version_id=strategy["strategy_version_id"],
            definition={"folds": "expanding", "train_sessions": 360},
        )
        experiment_approval = medallion_evidence_registry.record_research_approval(
            conn,
            artifact_type="EXPERIMENT_DEFINITION",
            artifact_id=experiment["experiment_version_id"],
            decision="APPROVED",
            approver="platform-owner",
            rationale="Reviewed the exact experiment definition for research use.",
            decided_at=datetime(2026, 12, 3, 10, 1, tzinfo=UTC),
        )
        report = build_research_preflight_report(
            conn,
            settings=_settings(),
            strategy_id="iron_condor_monitor",
            underlying="NIFTY",
            start_date=START,
            end_date=END,
            as_of=AS_OF,
            experiment_artifact={
                "experiment_id": "walk-forward-v1",
                "strategy_version_id": strategy["strategy_version_id"],
                "definition": {"folds": "expanding", "train_sessions": 360},
            },
        )
        governance = report["research_gate_audit"]
        assert governance["strategy_governance"]["immutable_approval_verified"] is True
        assert governance["strategy_governance"]["approval_record"]["approval_id"] == strategy_approval["approval_id"]
        assert governance["experiment_governance"]["immutable_definition_verified"] is True
        assert (
            governance["experiment_governance"]["approval_record"]["approval_id"]
            == experiment_approval["approval_id"]
        )
        assert report["research_execution_permitted"] is False
        assert report["backtest_execution_attempted"] is False
        assert report["decision_eligibility_asserted"] is False
        assert report["execution_authorized"] is False
    finally:
        conn.close()


def test_research_preflight_reports_unregistered_experiment_as_unverified() -> None:
    conn = _connection()
    try:
        report = build_research_preflight_report(
            conn,
            settings=_settings(),
            strategy_id="iron_condor_monitor",
            underlying="NIFTY",
            start_date=START,
            end_date=END,
            as_of=AS_OF,
            experiment_artifact={
                "experiment_id": "not-registered",
                "strategy_version_id": "a" * 64,
                "definition": {"folds": "expanding"},
            },
        )
        governance = report["research_gate_audit"]
        assert governance["experiment_governance"]["immutable_definition_verified"] is False
        assert governance["experiment_governance"]["reason"] == "EXPERIMENT_STRATEGY_VERSION_MISMATCH"
        assert report["research_execution_permitted"] is False
    finally:
        conn.close()
