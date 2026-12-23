"""Read-only evidence-aware status/query CLI for native reconciliations."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from nse_quant.data_platform.native_iron_condor_decision_cli_common import (
    JsonReportingArgumentParser,
    execute_cli,
    require_existing_database,
)
from nse_quant.data_platform.native_iron_condor_decision_reconciliation_boundary import (
    replay_reconciliation_with_authoritative_boundary,
)
from nse_quant.data_platform.native_strategy_coverage_evidence_links import (
    coverage_evidence_links_context,
    validate_coverage_evidence_links,
)
from nse_quant.data_platform.native_strategy_input_coverage import Rejected

VERSION = "native-iron-condor-decision-loop-status-cli@2"
COMMAND = "native-iron-condor-decision-loop-status"


def build_parser() -> JsonReportingArgumentParser:
    parser = JsonReportingArgumentParser(prog=COMMAND)
    parser.add_argument("--reconciliation-database", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--revision-id", required=True)
    parser.add_argument("--recording-fingerprint", required=True)
    return parser


def run_cli(argv: list[str] | None = None) -> dict[str, Any]:
    """Inspect and exactly replay a persisted evidence-aware reconciliation."""
    parser = build_parser()
    args = parser.parse_args(argv)
    database_path = require_existing_database(Path(args.reconciliation_database))
    import duckdb

    with duckdb.connect(str(database_path)) as target:
        result = replay_reconciliation_with_authoritative_boundary(
            target,
            run_id=args.run_id,
            expected_revision_id=args.revision_id,
            expected_recording_fingerprint=args.recording_fingerprint,
        )
    document = result["reconciliation"]
    coverage = document.get("coverage")
    if type(coverage) is not dict:
        raise Rejected("COVERAGE_REPORT_REQUIRED")
    if document.get("coverage_evidence_links_context") != coverage_evidence_links_context(coverage):
        raise Rejected("COVERAGE_EVIDENCE_LINKS_CONTEXT_CHANGED")
    validate_coverage_evidence_links(coverage)
    return {
        "run_id": args.run_id,
        "replayed": True,
        "reconciliation": document,
        "authoritative_boundary": result["authoritative_boundary"],
        "coverage_evidence_links_context": document["coverage_evidence_links_context"],
        "decision_eligibility_asserted": False,
    }


def main(argv: list[str] | None = None) -> int:
    return execute_cli(run_cli, argv)
