import duckdb

db = r"C:\Projects\nse_quant_platform\data\medallion\medallion.duckdb"
sid = "8f4a8cde2c0e417b93d80352045c7452"
conn = duckdb.connect(db, read_only=True)
try:
    silver_obs = conn.execute(
        """
        SELECT
            COUNT(*) AS silver_rows,
            COUNT(DISTINCT capture_event_id) AS distinct_events
        FROM "silver"."market_observations"
        WHERE capture_session_id = ?
        """,
        [sid],
    ).fetchone()
    print("SILVER_MARKET_OBSERVATIONS:", silver_obs)

    candidates = conn.execute(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema IN ('silver', 'ops', 'audit', 'main')
          AND (
              table_name ILIKE '%job%'
              OR table_name ILIKE '%receipt%'
              OR table_name ILIKE '%lineage%'
              OR table_name ILIKE '%norm%'
          )
        ORDER BY table_schema, table_name
        """
    ).fetchall()

    for schema, table in candidates:
        cols = [
            r[0]
            for r in conn.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = ? AND table_name = ?
                ORDER BY ordinal_position
                """,
                [schema, table],
            ).fetchall()
        ]
        if "capture_session_id" not in cols and "session_id" not in cols:
            continue
        sid_col = "capture_session_id" if "capture_session_id" in cols else "session_id"
        order_col = next(
            (c for c in ("completed_at", "updated_at", "created_at", "job_id") if c in cols),
            sid_col,
        )
        rows = conn.execute(
            f'SELECT * FROM "{schema}"."{table}" WHERE {sid_col} = ? ORDER BY {order_col} DESC LIMIT 20',
            [sid],
        ).fetchall()
        print(f"\n--- {schema}.{table} (rows={len(rows)}) ---")
        for r in rows:
            print(dict(zip(cols, r, strict=True)))
finally:
    conn.close()
