"""Sub-50ms in-memory decision engine decoupled from DuckDB/Medallion I/O.

Slow path (1-15m background): refreshes `PermissionEnvelope` from Medallion Gold.
Fast path (tick / 1-5s): evaluates exits and iron-condor entries purely in memory
using the live hot state from `decision_event_transport`.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any


@dataclass(frozen=True, slots=True)
class PermissionEnvelope:
    """Slow-path permission state refreshed periodically from Medallion Gold."""

    symbol: str
    as_of: datetime
    max_age_seconds: float
    trading_allowed: bool
    regime: str
    allowed_regimes: frozenset[str]
    vrp_gate_passed: bool
    max_open_positions: int = 1
    max_lots: int = 2
    size_multiplier: float = 1.0
    bundle_id: str | None = None

    def is_fresh(self, now: datetime) -> bool:
        age = (now - self.as_of).total_seconds()
        return 0.0 <= age <= self.max_age_seconds


@dataclass(frozen=True, slots=True)
class HotQuote:
    """Minimal in-memory option quote from the live WebSocket hot state."""

    tradingsymbol: str
    instrument_token: int
    expiry: date
    strike: float
    option_type: str  # "CE" or "PE"
    lot_size: int
    ltp: float
    bid: float | None
    ask: float | None
    volume: int
    oi: int
    delta: float | None
    received_at: datetime

    @property
    def mid_price(self) -> float | None:
        if self.bid is not None and self.ask is not None and self.ask >= self.bid > 0:
            return (self.bid + self.ask) * 0.5
        return self.ltp if self.ltp > 0 else None

    @property
    def spread_pct(self) -> float | None:
        if self.bid is None or self.ask is None or self.bid <= 0 or self.ask < self.bid:
            return None
        mid = (self.bid + self.ask) * 0.5
        return (self.ask - self.bid) / mid if mid > 0 else None


@dataclass(frozen=True, slots=True)
class OpenLegView:
    option_type: str
    strike: float
    side: str  # "SELL" or "BUY"
    quantity: int
    entry_price: float


@dataclass(frozen=True, slots=True)
class OpenPositionView:
    strategy_position_id: str
    underlying: str
    expiry: date
    entry_credit: float  # total net credit received (positive)
    legs: tuple[OpenLegView, ...]


@dataclass(frozen=True, slots=True)
class FastDecision:
    action: str  # "HOLD" | "ENTER" | "EXIT" | "BLOCK"
    reason: str
    symbol: str
    ts: datetime
    position_id: str | None = None
    legs: tuple[dict[str, Any], ...] = ()
    net_credit: float | None = None
    unrealized_pnl: float | None = None
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class FastIronCondorConfig:
    stale_seconds: float = 300.0
    wing_distance_points: float = 200.0
    min_credit: float = 20.0
    min_days_to_expiry: int = 25
    max_days_to_expiry: int = 40
    short_delta_min: float = 0.10
    short_delta_max: float = 0.15
    max_spread_pct: float = 0.05
    min_oi: int = 50_000
    min_volume: int = 500
    profit_target_pct: float = 50.0
    stop_loss_credit_multiple: float = 2.0
    time_stop_days: int = 21


class FastDecisionEngine:
    """Stateless-per-tick decision engine for live or paper execution."""

    def __init__(
        self,
        *,
        config: FastIronCondorConfig | None = None,
        kill_switch_active: Callable[[], bool] | None = None,
        on_decision: Callable[[FastDecision], None] | None = None,
    ) -> None:
        self.config = config or FastIronCondorConfig()
        self._kill_switch_active = kill_switch_active or (lambda: False)
        self._on_decision = on_decision
        self._permission: PermissionEnvelope | None = None

    def update_permission(self, envelope: PermissionEnvelope) -> None:
        """Atomically swap the slow-path permission envelope."""
        self._permission = envelope

    def evaluate(
        self,
        *,
        symbol: str,
        now: datetime,
        spot_price: float,
        spot_ts: datetime,
        quotes: list[HotQuote],
        open_positions: list[OpenPositionView],
    ) -> FastDecision:
        now_utc = now.astimezone(UTC)

        # 1. Safety & Freshness Gate (O(1))
        if self._kill_switch_active():
            return self._emit(FastDecision("BLOCK", "kill_switch_active", symbol, now_utc))

        spot_age = (now_utc - spot_ts.astimezone(UTC)).total_seconds()
        if not math.isfinite(spot_price) or spot_price <= 0 or not (0.0 <= spot_age <= self.config.stale_seconds):
            return self._emit(
                FastDecision(
                    "BLOCK",
                    "spot_stale_or_invalid",
                    symbol,
                    now_utc,
                    details={"spot_price": spot_price, "spot_age_seconds": spot_age},
                )
            )

        # 2. Open-Position Exit Check (Priority Over Entries)
        if open_positions:
            exit_decision = self._check_exits(symbol, now_utc, quotes, open_positions)
            if exit_decision is not None:
                return self._emit(exit_decision)

        # 3. Slow-Path Permission Gate (O(1))
        perm = self._permission
        if perm is None or perm.symbol != symbol:
            return self._emit(FastDecision("HOLD", "permission_envelope_missing", symbol, now_utc))
        if not perm.is_fresh(now_utc):
            return self._emit(FastDecision("HOLD", "permission_envelope_stale", symbol, now_utc))
        if len(open_positions) >= perm.max_open_positions:
            return self._emit(FastDecision("HOLD", "max_open_positions_reached", symbol, now_utc))
        if not perm.trading_allowed:
            return self._emit(FastDecision("HOLD", "trading_not_allowed", symbol, now_utc))
        if perm.regime not in perm.allowed_regimes:
            return self._emit(
                FastDecision("HOLD", "regime_not_allowed", symbol, now_utc, details={"regime": perm.regime})
            )
        if not perm.vrp_gate_passed:
            return self._emit(FastDecision("HOLD", "vrp_gate_rejected", symbol, now_utc))

        # 4. Fast Entry Construction & Microstructure Check
        entry_decision = self._build_iron_condor(symbol, now_utc, quotes, perm)
        return self._emit(entry_decision)

    def _check_exits(
        self,
        symbol: str,
        now_utc: datetime,
        quotes: list[HotQuote],
        open_positions: list[OpenPositionView],
    ) -> FastDecision | None:
        cfg = self.config
        quote_map = {(q.expiry, q.option_type, q.strike): q for q in quotes}
        today = now_utc.date()

        for pos in open_positions:
            if pos.underlying != symbol:
                continue
            dte = (pos.expiry - today).days
            if dte <= cfg.time_stop_days:
                return FastDecision(
                    "EXIT",
                    "time_stop",
                    symbol,
                    now_utc,
                    position_id=pos.strategy_position_id,
                    details={"dte": dte},
                )

            unrealized_pnl = 0.0
            missing_quote = False
            for leg in pos.legs:
                q = quote_map.get((pos.expiry, leg.option_type, leg.strike))
                mark = q.mid_price if q is not None else None
                if mark is None:
                    missing_quote = True
                    break
                if leg.side == "SELL":
                    unrealized_pnl += (leg.entry_price - mark) * leg.quantity
                else:
                    unrealized_pnl += (mark - leg.entry_price) * leg.quantity

            if missing_quote:
                continue

            profit_target = pos.entry_credit * (cfg.profit_target_pct / 100.0)
            stop_loss = -pos.entry_credit * cfg.stop_loss_credit_multiple

            if unrealized_pnl >= profit_target:
                return FastDecision(
                    "EXIT",
                    "profit_target",
                    symbol,
                    now_utc,
                    position_id=pos.strategy_position_id,
                    unrealized_pnl=unrealized_pnl,
                )
            if unrealized_pnl <= stop_loss:
                return FastDecision(
                    "EXIT",
                    "stop_loss",
                    symbol,
                    now_utc,
                    position_id=pos.strategy_position_id,
                    unrealized_pnl=unrealized_pnl,
                )
        return None

    def _build_iron_condor(
        self,
        symbol: str,
        now_utc: datetime,
        quotes: list[HotQuote],
        perm: PermissionEnvelope,
    ) -> FastDecision:
        cfg = self.config
        today = now_utc.date()

        # Filter to target DTE window and fresh quotes
        by_expiry: dict[date, list[HotQuote]] = {}
        for q in quotes:
            dte = (q.expiry - today).days
            if not (cfg.min_days_to_expiry <= dte <= cfg.max_days_to_expiry):
                continue
            if (now_utc - q.received_at.astimezone(UTC)).total_seconds() > cfg.stale_seconds:
                continue
            by_expiry.setdefault(q.expiry, []).append(q)

        if not by_expiry:
            return FastDecision("HOLD", "no_eligible_expiry", symbol, now_utc)

        target_expiry = min(by_expiry)
        chain = by_expiry[target_expiry]
        lookup = {(q.option_type, q.strike): q for q in chain}

        # Select short CE and short PE within target delta band (closest to midpoint)
        target_delta = (cfg.short_delta_min + cfg.short_delta_max) * 0.5
        short_ce = self._pick_short_leg(chain, "CE", cfg.short_delta_min, cfg.short_delta_max, target_delta)
        short_pe = self._pick_short_leg(chain, "PE", cfg.short_delta_min, cfg.short_delta_max, target_delta)
        if short_ce is None or short_pe is None:
            return FastDecision("HOLD", "short_delta_legs_unavailable", symbol, now_utc)

        long_ce = lookup.get(("CE", short_ce.strike + cfg.wing_distance_points))
        long_pe = lookup.get(("PE", short_pe.strike - cfg.wing_distance_points))
        if long_ce is None or long_pe is None:
            return FastDecision("HOLD", "wing_legs_unavailable", symbol, now_utc)

        # Microstructure & liquidity check on all 4 legs
        four_legs = (short_ce, short_pe, long_ce, long_pe)
        for q in four_legs:
            spread = q.spread_pct
            if (
                q.mid_price is None
                or spread is None
                or spread > cfg.max_spread_pct
                or q.oi < cfg.min_oi
                or q.volume < cfg.min_volume
            ):
                return FastDecision(
                    "HOLD",
                    "liquidity_or_spread_rejected",
                    symbol,
                    now_utc,
                    details={"tradingsymbol": q.tradingsymbol, "oi": q.oi, "volume": q.volume, "spread_pct": spread},
                )

        assert short_ce.mid_price and short_pe.mid_price and long_ce.mid_price and long_pe.mid_price
        net_credit = (short_ce.mid_price + short_pe.mid_price) - (long_ce.mid_price + long_pe.mid_price)
        if net_credit < cfg.min_credit:
            return FastDecision(
                "HOLD",
                "credit_below_minimum",
                symbol,
                now_utc,
                net_credit=net_credit,
            )

        lots = max(1, min(perm.max_lots, int(round(perm.max_lots * perm.size_multiplier))))
        legs_payload = (
            {
                "side": "SELL",
                "lots": lots,
                "tradingsymbol": short_ce.tradingsymbol,
                "strike": short_ce.strike,
                "option_type": "CE",
                "price": short_ce.mid_price,
            },
            {
                "side": "SELL",
                "lots": lots,
                "tradingsymbol": short_pe.tradingsymbol,
                "strike": short_pe.strike,
                "option_type": "PE",
                "price": short_pe.mid_price,
            },
            {
                "side": "BUY",
                "lots": lots,
                "tradingsymbol": long_ce.tradingsymbol,
                "strike": long_ce.strike,
                "option_type": "CE",
                "price": long_ce.mid_price,
            },
            {
                "side": "BUY",
                "lots": lots,
                "tradingsymbol": long_pe.tradingsymbol,
                "strike": long_pe.strike,
                "option_type": "PE",
                "price": long_pe.mid_price,
            },
        )
        return FastDecision(
            action="ENTER",
            reason="iron_condor_entry_ready",
            symbol=symbol,
            ts=now_utc,
            legs=legs_payload,
            net_credit=net_credit,
            details={"expiry": target_expiry.isoformat(), "regime": perm.regime, "bundle_id": perm.bundle_id},
        )

    @staticmethod
    def _pick_short_leg(
        chain: list[HotQuote],
        option_type: str,
        delta_min: float,
        delta_max: float,
        target_delta: float,
    ) -> HotQuote | None:
        candidates = [
            q
            for q in chain
            if q.option_type == option_type and q.delta is not None and delta_min <= abs(q.delta) <= delta_max
        ]
        if not candidates:
            return None
        return min(candidates, key=lambda q: abs(abs(q.delta or 0.0) - target_delta))

    def _emit(self, decision: FastDecision) -> FastDecision:
        if self._on_decision is not None:
            self._on_decision(decision)
        return decision
