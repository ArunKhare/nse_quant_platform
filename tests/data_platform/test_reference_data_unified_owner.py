from __future__ import annotations

import duckdb

from nse_quant.data_platform.reference_data_silver import (
    initialize_reference_data_silver,
)


def test_reference_data_silver_initializes_inside_unified_medallion_owner(tmp_path) -> None:
    path = tmp_path / "medallion.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute("CREATE SCHEMA bronze")
        conn.execute("CREATE SCHEMA gold")
        conn.execute("CREATE SCHEMA silver")
        conn.execute("CREATE SCHEMA medallion_audit")
        initialize_reference_data_silver(conn, allow_shared_catalog=True)
        tables = {
            (row[0], row[1])
            for row in conn.execute(
                "SELECT table_schema, table_name FROM information_schema.tables "
                "WHERE table_catalog=current_database()"
            ).fetchall()
        }
        assert ("silver", "reference_data_assessments") in tables
        assert ("silver", "reference_data_records") in tables


def test_reference_data_silver_rejects_shared_catalog_without_medallion_schemas(tmp_path) -> None:
    path = tmp_path / "not-medallion.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute("CREATE SCHEMA silver")
        try:
            initialize_reference_data_silver(conn, allow_shared_catalog=True)
        except ValueError as exc:
            assert str(exc) == "REFERENCE_SILVER_UNIFIED_OWNER_SCHEMA_REQUIRED"
        else:
            raise AssertionError("shared reference Silver accepted a non-Medallion catalog")
