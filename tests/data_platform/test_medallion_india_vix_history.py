from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.medallion_india_vix_history import (
    IndiaVixHistoryRejected,
    import_csv,
    parse_csv,
    read_eod_history,
)

HEADER = "Date,Open,High,Low,Close,Prev. Close,Change,% Change\n"
ROWS = (
    "01-Jan-2019,16.0,16.4,15.15,15.325,16.0,-0.68,-4.22\n"
    "02-Jan-2019,15.325,16.9475,14.8375,16.3875,15.325,1.06,6.93\n"
    "03-Jan-2019,16.3875,17.1475,15.435,16.79,16.3875,0.4,2.46\n"
    "12-Feb-2021,0,0,0,23.045,0,23.05,\n"
)


def _database(path: Path) -> None:
    with duckdb.connect(str(path)) as conn:
        BronzeEventStore(conn).initialize()
        AuditLedger(conn).initialize()


def test_parser_preserves_close_on_partial_ohlc_row() -> None:
    rows = parse_csv((HEADER + ROWS).encode())
    assert len(rows) == 4
    assert rows[-1]["close"] == 23.045
    assert rows[-1]["quality_state"] == "partial_ohlc_close_valid"
    assert rows[-1]["percent_change"] is None


def test_parser_rejects_duplicate_dates_and_bad_ohlc() -> None:
    duplicate = HEADER + ROWS.splitlines()[0] + "\n" + ROWS.splitlines()[0] + "\n"
    with pytest.raises(IndiaVixHistoryRejected, match="DATES_NOT_UNIQUE"):
        parse_csv(duplicate.encode())
    invalid = HEADER + "01-Jan-2019,16,15,15,15.5,16,-0.5,-3.1\n"
    with pytest.raises(IndiaVixHistoryRejected, match="OHLC_RELATIONSHIP"):
        parse_csv(invalid.encode())


def test_import_is_audited_exact_retry_and_source_pinned(tmp_path: Path) -> None:
    db = tmp_path / "medallion.duckdb"
    source = tmp_path / "india_vix.csv"
    source.write_text(HEADER + ROWS, encoding="utf-8")
    _database(db)
    imported_at = datetime(2026, 12, 2, 3, 0, tzinfo=UTC)
    with duckdb.connect(str(db)) as conn:
        first = import_csv(
            conn, path=source, actor_id="medallion_store_owner",
            code_revision="a" * 40, imported_at=imported_at,
        )
        retry = import_csv(
            conn, path=source, actor_id="medallion_store_owner",
            code_revision="a" * 40, imported_at=imported_at,
        )
        assert first["status"] == "IMPORTED"
        assert first["row_count"] == 4
        assert first["quality_counts"]["partial_ohlc_close_valid"] == 1
        assert retry["status"] == "EXACT_RETRY"
        history = read_eod_history(conn, as_of=datetime(2026, 12, 2, 4, tzinfo=UTC))
        assert len(history) == 4
        assert history[-1]["close"] == 23.045
        assert history[-1]["quality_state"] == "partial_ohlc_close_valid"
        assert all(row["decision_eligibility_asserted"] is False for row in history)
        assert all(len(row["capture_event_id"]) == 64 for row in history)
        assert conn.execute("SELECT count(*) FROM silver.india_vix_history_imports").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM bronze.event_variants").fetchone() == (4,)


def test_changed_file_with_same_dates_is_not_silently_merged(tmp_path: Path) -> None:
    db = tmp_path / "medallion.duckdb"
    source = tmp_path / "india_vix.csv"
    source.write_text(HEADER + ROWS, encoding="utf-8")
    _database(db)
    with duckdb.connect(str(db)) as conn:
        imported_at = datetime(2026, 12, 2, 3, 0, tzinfo=UTC)
        import_csv(
            conn, path=source, actor_id="owner", code_revision="b" * 40,
            imported_at=imported_at,
        )
        source.write_text(HEADER + ROWS.replace("16.79", "16.80"), encoding="utf-8")
        import_csv(
            conn, path=source, actor_id="owner", code_revision="b" * 40,
            imported_at=imported_at,
        )
        with pytest.raises(IndiaVixHistoryRejected, match="MULTIPLE_SOURCE_VARIANTS"):
            read_eod_history(conn, as_of=datetime(2026, 12, 2, 4, tzinfo=UTC))



def test_updated_full_history_file_accepts_identical_overlap_and_appends_new_sessions(tmp_path: Path) -> None:
    db = tmp_path / "medallion.duckdb"
    source = tmp_path / "india_vix.csv"
    source.write_text(HEADER + ROWS, encoding="utf-8")
    _database(db)
    first_import = datetime(2026, 12, 2, 3, 0, tzinfo=UTC)
    second_import = datetime(2026, 12, 2, 4, 0, tzinfo=UTC)
    with duckdb.connect(str(db)) as conn:
        first = import_csv(
            conn, path=source, actor_id="owner", code_revision="c" * 40,
            imported_at=first_import,
        )
        source.write_text(
            HEADER + ROWS + "13-Feb-2021,23.045,23.5,22.8,23.1,23.045,0.055,0.24\\n",
            encoding="utf-8",
        )
        second = import_csv(
            conn, path=source, actor_id="owner", code_revision="c" * 40,
            imported_at=second_import,
        )
        history = read_eod_history(conn, as_of=datetime(2026, 12, 2, 5, tzinfo=UTC))
        assert first["status"] == "IMPORTED"
        assert second["status"] == "IMPORTED"
        assert len(history) == 5
        assert history[0]["source_file_sha256"] == second["source_file_sha256"]
        assert history[0]["source_variant_count"] == 2
        assert history[-1]["trade_date"].isoformat() == "2021-02-13"
        assert history[-1]["close"] == 16.9
