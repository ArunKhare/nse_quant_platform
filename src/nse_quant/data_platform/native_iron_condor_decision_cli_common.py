"""Shared fail-closed CLI utilities for native iron-condor decision entrypoints."""

from __future__ import annotations

import argparse
from collections.abc import Callable
from pathlib import Path
from typing import Any, NoReturn

import structlog

from nse_quant.data_platform.json_codec import JSONDecodeError, dumps_str, loads
from nse_quant.data_platform.native_iron_condor_decision_run_orchestrator import (
    NativeDecisionRunRequest,
)
from nse_quant.data_platform.native_iron_condor_portfolio_risk_decision import (
    NativePortfolioRiskDecisionInputBundle,
    PortfolioRiskSettings,
)
from nse_quant.data_platform.native_iron_condor_strategy_decision import (
    NativeStrategyDecisionInputBundle,
)
from nse_quant.data_platform.native_strategy_input_coverage import Rejected

logger = structlog.get_logger(__name__)


class JsonReportingArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that raises Rejected so CLI failures emit structured JSON."""

    def error(self, message: str) -> NoReturn:
        raise Rejected(f"CLI_ARGUMENT_INVALID:{message}")


def load_json_document(path: Path, label: str) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise Rejected(f"{label}_FILE_REQUIRED")
    try:
        value = loads(path.read_bytes())
    except (OSError, JSONDecodeError) as error:
        raise Rejected(f"{label}_JSON_INVALID") from error
    if type(value) is not dict:
        raise Rejected(f"{label}_DOCUMENT_REQUIRED")
    return value


def require_existing_database(path: Path, label: str = "RECONCILIATION_DATABASE") -> Path:
    if path.is_symlink() or not path.is_file():
        raise Rejected(f"{label}_REQUIRED")
    return path


def parse_decision_run_request(document: dict[str, Any]) -> NativeDecisionRunRequest:
    try:
        return NativeDecisionRunRequest(
            run_id=document["run_id"],
            actor_id=document["actor_id"],
            code_revision=document["code_revision"],
            strategy_bundle=NativeStrategyDecisionInputBundle(**document["strategy_bundle"]),
            portfolio_risk_bundle=NativePortfolioRiskDecisionInputBundle(
                **{
                    **document["portfolio_risk_bundle"],
                    "settings": PortfolioRiskSettings(**document["portfolio_risk_bundle"]["settings"]),
                }
            ),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise Rejected(f"REQUEST_PAYLOAD_INVALID:{type(error).__name__}") from error


def _serialize_default(value: object) -> object:
    if hasattr(value, "model_dump"):
        return value.model_dump()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def execute_cli(runner: Callable[[list[str] | None], Any], argv: list[str] | None = None) -> int:
    try:
        result = runner(argv)
    except Rejected as error:
        logger.warning("native_decision_cli_rejected", reason=str(error))
        print(dumps_str({"rejected": str(error)}, sort_keys=True))
        return 2
    print(dumps_str(result, sort_keys=True, default=_serialize_default))
    return 0
