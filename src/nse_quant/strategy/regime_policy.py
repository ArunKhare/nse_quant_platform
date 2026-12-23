"""Regime-aware strategy eligibility evaluation."""

from __future__ import annotations

import json
import logging
import math
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from nse_quant.persistence.duckdb_store import DuckDBStore

logger = logging.getLogger(__name__)
MAX_POLICY_BYTES = 1_048_576


@dataclass(frozen=True)
class RegimePolicy:
    strategy: str
    allowed_regimes: set[str]
    blocked_regimes: set[str] = field(default_factory=set)
    require_iv_rank_available: bool = True

    @classmethod
    def from_dict(
        cls,
        strategy: str,
        payload: dict[str, Any],
    ) -> RegimePolicy:
        allowed_raw = payload.get("allowed_regimes", [])
        blocked_raw = payload.get("blocked_regimes", [])
        if not isinstance(allowed_raw, (list, set, tuple, frozenset)) or not all(
            isinstance(item, str) for item in allowed_raw
        ):
            raise TypeError("allowed_regimes must be a collection of strings")
        if not isinstance(blocked_raw, (list, set, tuple, frozenset)) or not all(
            isinstance(item, str) for item in blocked_raw
        ):
            raise TypeError("blocked_regimes must be a collection of strings")
        require_iv_rank = payload.get("require_iv_rank_available", True)
        if type(require_iv_rank) is not bool:
            raise TypeError("require_iv_rank_available must be a boolean")
        return cls(
            strategy=strategy,
            allowed_regimes=set(allowed_raw),
            blocked_regimes=set(blocked_raw),
            require_iv_rank_available=require_iv_rank,
        )


@dataclass(frozen=True)
class PolicyDecision:
    strategy: str
    regime: str | None
    allowed: bool
    reasons: list[str]
    checks: dict[str, bool]


def load_policy(
    path: str | Path,
    *,
    strategy: str = "iron_condor",
) -> RegimePolicy:
    policy_path = Path(path)
    if policy_path.is_symlink() or not policy_path.is_file():
        raise ValueError(f"Policy path must be a regular file: {policy_path}")
    raw = policy_path.read_bytes()
    if len(raw) > MAX_POLICY_BYTES:
        raise ValueError(f"Policy file exceeds maximum size ({MAX_POLICY_BYTES} bytes)")
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise TypeError("Policy document must be a JSON object")

    strategy_payload = payload.get(strategy)
    if not isinstance(strategy_payload, dict):
        raise TypeError(f"No policy configured for strategy: {strategy}")

    return RegimePolicy.from_dict(
        strategy=strategy,
        payload=strategy_payload,
    )


def evaluate_regime_policy(
    *,
    store: DuckDBStore,
    policy: RegimePolicy,
    underlying: str,
    iv_rank: float | None,
) -> PolicyDecision:
    store_lock = getattr(store, "lock", None)
    with nullcontext() if store_lock is None else store_lock:
        regime_record = store.latest_daily_iv_regime(underlying=underlying)

    regime = regime_record["iv_regime"] if regime_record else None

    reasons: list[str] = []
    checks: dict[str, bool] = {}

    regime_available = regime is not None
    checks["regime_available"] = regime_available

    if not regime_available:
        reasons.append("IV regime unavailable")
    else:
        checks["regime_not_blocked"] = regime not in policy.blocked_regimes
        if regime in policy.blocked_regimes:
            reasons.append(f"Regime blocked: {regime}")

        if policy.allowed_regimes:
            checks["regime_allowed"] = regime in policy.allowed_regimes
            if regime not in policy.allowed_regimes:
                reasons.append(f"Regime not allowed: {regime}")
        else:
            checks["regime_allowed"] = True

    iv_rank_available = (
        iv_rank is not None
        and not isinstance(iv_rank, bool)
        and isinstance(iv_rank, (int, float))
        and math.isfinite(float(iv_rank))
    )
    checks["iv_rank_available"] = iv_rank_available

    if policy.require_iv_rank_available and not iv_rank_available:
        reasons.append("IV rank unavailable")

    allowed = all(
        (
            checks.get("regime_available", False),
            checks.get("regime_not_blocked", False),
            checks.get("regime_allowed", False),
        )
    )
    if policy.require_iv_rank_available:
        allowed = allowed and iv_rank_available

    if not allowed:
        logger.info(
            "Regime policy rejected strategy=%s underlying=%s regime=%s reasons=%s",
            policy.strategy,
            underlying,
            regime,
            reasons,
        )
    else:
        logger.debug(
            "Regime policy allowed strategy=%s underlying=%s regime=%s",
            policy.strategy,
            underlying,
            regime,
        )

    return PolicyDecision(
        strategy=policy.strategy,
        regime=regime,
        allowed=allowed,
        reasons=reasons,
        checks=checks,
    )
