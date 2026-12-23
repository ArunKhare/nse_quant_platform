#!/usr/bin/env python3
"""Dynamically collect live schema & row-count metrics from Unified Medallion DuckDBs
and optionally inject them into medallion_pipeline_explorer-20.html.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
from medallion_fs_operational_metrics import collect_all_supporting_metrics

DEFAULT_DBS = {
    "medallion.duckdb": Path("data/medallion/medallion.duckdb"),
    "option_chain_bronze.duckdb": Path("data/medallion/bronze/native_iv30/option_chain_bronze.duckdb"),
    "option_stream_bronze.duckdb": Path("data/medallion/bronze/option_stream/option_stream_bronze.duckdb"),
}
SCRIPT_DIR = Path(__file__).resolve().parent


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def collect_db_metrics(label: str, db_path: Path, sample_limit: int = 2) -> dict[str, Any]:
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        table_rows = conn.execute(
            """
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_catalog = current_database()
              AND table_type = 'BASE TABLE'
            ORDER BY table_schema, table_name
            """
        ).fetchall()

        tables: list[dict[str, Any]] = []
        for schema, table in table_rows:
            fqn = f"{quote_ident(str(schema))}.{quote_ident(str(table))}"
            row_result = conn.execute(f"SELECT count(*) FROM {fqn}").fetchone()
            if row_result is None:
                raise RuntimeError(f"Failed to retrieve row count for {fqn}")
            row_count = int(row_result[0])

            pk_cols = {str(r[1]) for r in conn.execute(f"PRAGMA table_info({fqn})").fetchall() if r[5]}
            col_rows = conn.execute(
                """
                SELECT column_name, data_type, is_nullable
                FROM information_schema.columns
                WHERE table_catalog = current_database()
                  AND table_schema = ?
                  AND table_name = ?
                ORDER BY ordinal_position
                """,
                [schema, table],
            ).fetchall()
            columns: list[dict[str, Any]] = [
                {
                    "name": str(c[0]),
                    "type": str(c[1]),
                    "primary_key": str(c[0]) in pk_cols,
                    "nullable": str(c[2]).upper() == "YES",
                }
                for c in col_rows
            ]

            samples: list[dict[str, Any]] = []
            if sample_limit > 0 and row_count > 0:
                raw_samples = conn.execute(f"SELECT * FROM {fqn} LIMIT {int(sample_limit)}").fetchall()
                col_names = [str(c["name"]) for c in columns]
                for sr in raw_samples:
                    item: dict[str, Any] = {}
                    for k, v in zip(col_names, sr, strict=False):
                        if isinstance(v, (bytes, bytearray, memoryview)):
                            item[k] = f"<BLOB {len(v)} bytes>"
                        else:
                            item[k] = v
                    samples.append(item)

            tables.append(
                {
                    "db": label,
                    "schema": str(schema),
                    "table": str(table),
                    "row_count": row_count,
                    "columns": columns,
                    "sample_rows": samples,
                }
            )

        return {
            "db": label,
            "path": str(db_path.resolve()),
            "table_count": len(tables),
            "total_rows": sum(t["row_count"] for t in tables),
            "tables": tables,
        }
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--medallion-db", type=Path, default=DEFAULT_DBS["medallion.duckdb"])
    parser.add_argument("--option-chain-db", type=Path, default=DEFAULT_DBS["option_chain_bronze.duckdb"])
    parser.add_argument("--option-stream-db", type=Path, default=DEFAULT_DBS["option_stream_bronze.duckdb"])
    parser.add_argument("--out-json", type=Path, default=Path("reports/medallion/medallion_metrics_live.json"))
    parser.add_argument("--html-template", type=Path, default=SCRIPT_DIR / "medallion_pipeline_explorer-v20.html")
    parser.add_argument("--out-html", type=Path, default=SCRIPT_DIR / "medallion_pipeline_explorer-live.html")
    parser.add_argument("--sample-limit", type=int, default=2)
    args = parser.parse_args()

    db_map = {
        "medallion.duckdb": args.medallion_db,
        "option_chain_bronze.duckdb": args.option_chain_db,
        "option_stream_bronze.duckdb": args.option_stream_db,
    }

    per_db: dict[str, Any] = {}
    all_tables: list[dict[str, Any]] = []
    for label, path in db_map.items():
        if not path.exists():
            print(f"[skip] Missing {path}")
            continue
        metrics = collect_db_metrics(label, path, sample_limit=args.sample_limit)
        per_db[label] = {k: v for k, v in metrics.items() if k != "tables"}
        all_tables.extend(metrics["tables"])

    supporting = collect_all_supporting_metrics(args.data_root)
    payload = {
        "collected_at": datetime.now(UTC).isoformat(),
        "databases": per_db,
        "table_count": len(all_tables),
        "tables": all_tables,
        "supporting_metrics": supporting,
    }
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    print(f"Wrote {args.out_json} ({len(all_tables)} tables across {len(per_db)} DBs)")

    if args.html_template.exists() and all_tables:
        html = args.html_template.read_text(encoding="utf-8")
        embedded = json.dumps(all_tables, separators=(",", ":"), default=str).replace("</", "<\\/")
        updated, count = re.subn(
            r"const TABLES = \[.*?\];",
            lambda _: f"const TABLES = {embedded};",
            html,
            count=1,
            flags=re.DOTALL,
        )
        supporting = collect_all_supporting_metrics(args.data_root)
        embedded_supporting = json.dumps(supporting, separators=(",", ":"), default=str).replace("</", "<\\/")
        updated, _ = re.subn(
            r"const SUPPORTING_METRICS = \{.*?\};",
            lambda _: f"const SUPPORTING_METRICS = {embedded_supporting};",
            updated,
            count=1,
            flags=re.DOTALL,
        )
        if count:
            args.out_html.write_text(updated, encoding="utf-8")
            print(f"Wrote {args.out_html} with live DuckDB metrics.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
