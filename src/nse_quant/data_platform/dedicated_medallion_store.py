"""Shared dedicated-database lifecycle and schema invariants for Silver/Gold stores."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import structlog

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.contracts import DatasetContract
from nse_quant.data_platform.json_codec import canonical_utf8_bytes
from nse_quant.data_platform.native_strategy_input_coverage import Rejected

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class DedicatedMedallionStoreSpec:
    schema: str  # "silver" or "gold"
    domain: tuple[str, str, str, str]  # (versions, sets, observations, attempts)
    contract: DatasetContract
    definition: tuple[Any, ...]
    error_prefix: str

    @property
    def tables(self) -> set[tuple[str, str]]:
        return {(self.schema, name) for name in self.domain} | {
            ("medallion_audit", name) for name in ("schema_versions", "dataset_contracts", "jobs", "job_events")
        }

    def table(self, index: int) -> str:
        return f"{self.schema}.{self.domain[index]}"

    def verify_owned(self, target: Any, *, complete: bool) -> None:
        paths = target.execute("SELECT path FROM duckdb_databases() WHERE database_name=current_database()").fetchall()
        if len(paths) != 1 or not paths[0][0]:
            raise Rejected(f"FILE_BACKED_{self.error_prefix}_REQUIRED")
        rows = target.execute(
            "SELECT table_schema,table_name,table_type FROM information_schema.tables "
            "WHERE table_catalog=current_database() LIMIT 9"
        ).fetchall()
        known = {(schema, table) for schema, table, _kind in rows}
        if (
            known - self.tables
            or any(kind != "BASE TABLE" for _schema, _table, kind in rows)
            or (complete and known != self.tables)
        ):
            raise Rejected(f"DEDICATED_{self.error_prefix}_REQUIRED")

    def ensure_empty_for_init(self, target: Any) -> None:
        self.verify_owned(target, complete=False)
        if target.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_catalog=current_database() LIMIT 1"
        ).fetchone():
            raise Rejected(f"EMPTY_{self.error_prefix}_INITIALIZATION_REQUIRED")

    def verify_schema(self, target: Any, *, check_contract_and_audit: bool = True) -> None:
        self.verify_owned(target, complete=True)
        versions = self.table(0)
        if target.execute(
            f"SELECT version,CASE WHEN octet_length(definition)<=32768 THEN definition END FROM {versions} LIMIT 2"
        ).fetchall() != [(1, canonical_utf8_bytes(self.definition))]:
            raise Rejected(f"{self.error_prefix}_DEFINITION_DRIFT")
        if check_contract_and_audit:
            if target.execute(
                "SELECT CASE WHEN length(fingerprint)<=64 THEN fingerprint END,"
                "CASE WHEN octet_length(encode(contract_json))<=32768 "
                "THEN contract_json END FROM medallion_audit.dataset_contracts "
                "WHERE dataset_name=? AND contract_version='1'",
                [self.contract.name],
            ).fetchall() != [(self.contract.fingerprint, self.contract.canonical_json())]:
                raise Rejected(f"{self.error_prefix}_CONTRACT_DRIFT")
            if target.execute("SELECT version FROM medallion_audit.schema_versions LIMIT 2").fetchall() != [(1,)]:
                raise Rejected(f"{self.error_prefix}_AUDIT_SCHEMA_DRIFT")

    def initialize_with_ddl(
        self,
        target: Any,
        *,
        sets_ddl: str,
        observations_ddl: str,
        attempts_ddl: str,
    ) -> None:
        self.ensure_empty_for_init(target)
        AuditLedger(target).initialize()
        versions = self.table(0)
        target.execute("BEGIN TRANSACTION")
        try:
            target.execute(f"CREATE SCHEMA {self.schema}")
            target.execute(f"CREATE TABLE {versions} (version INTEGER PRIMARY KEY,definition BLOB NOT NULL)")
            target.execute(
                f"INSERT INTO {versions} VALUES (1,?)",
                [canonical_utf8_bytes(self.definition)],
            )
            target.execute(sets_ddl)
            target.execute(observations_ddl)
            target.execute(attempts_ddl)
            target.execute("COMMIT")
        except BaseException:
            target.execute("ROLLBACK")
            raise
        AuditLedger(target).register_contract(self.contract)
        logger.info(
            "dedicated_medallion_store_initialized",
            schema=self.schema,
            contract=self.contract.name,
        )
