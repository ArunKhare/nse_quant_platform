"""Cash-stock swing strategy: proposal-only, paper-mode ready.

Consumes the research signal from nse_quant.research.cash_stock_swing and
emits a TradeProposal. Never submits, modifies, or cancels an order.
"""

from __future__ import annotations

import logging
import math
from datetime import date, datetime
from typing import Any, cast

import pandas as pd

from nse_quant.core.constants import IST
from nse_quant.core.models import (
    GateResult,
    Instrument,
    Leg,
    OptionType,
    OrderSide,
    TradeProposal,
)
from nse_quant.core.settings import get_settings
from nse_quant.research.cash_stock_swing import (
    CashStockSwingSettings,
    generate_signal,
)

logger = logging.getLogger(__name__)


def _finite_positive(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) and number > 0 else None


class CashStockSwingStrategy:
    """Evaluate daily candles and produce a cash-stock swing TradeProposal."""

    strategy_name = "cash_stock_swing"

    def __init__(self, settings: Any | None = None) -> None:
        self.settings = settings or get_settings()
        self.signal_settings = CashStockSwingSettings()

    def evaluate(
        self,
        candles: list[dict[str, Any]],
        event_risk_active: bool = False,
        symbol: str = "UNKNOWN",
        *,
        as_of_date: date | None = None,
        instrument: Instrument | None = None,
    ) -> tuple[TradeProposal | None, list[GateResult]]:
        if not candles:
            logger.debug("Cash stock swing skipped empty candles symbol=%s", symbol)
            return None, []

        frame = pd.DataFrame(candles)
        signal = generate_signal(
            candles=frame,
            settings=self.signal_settings,
            event_risk_active=event_risk_active,
        )

        gates: list[GateResult] = []

        if not signal.get("available") or not signal.get("entry_signal"):
            gates.append(
                GateResult(
                    gate="cash_stock_swing_entry",
                    passed=False,
                    reason="no_entry_signal",
                    details=signal,
                )
            )
            logger.debug("Cash stock swing no entry signal symbol=%s", symbol)
            return None, gates

        entry = _finite_positive(signal.get("entry_price"))
        stop = _finite_positive(signal.get("stop_price"))
        target = _finite_positive(signal.get("target_price"))
        if entry is None or stop is None or target is None:
            gates.append(
                GateResult(
                    gate="cash_stock_swing_entry",
                    passed=False,
                    reason="invalid_signal_prices",
                    details=signal,
                )
            )
            logger.warning("Cash stock swing invalid signal prices symbol=%s", symbol)
            return None, gates

        gates.append(
            GateResult(
                gate="cash_stock_swing_entry",
                passed=True,
                reason="entry_signal",
                details=signal,
            )
        )

        proposal_date = as_of_date or datetime.now(IST).date()
        resolved_instrument = instrument or Instrument(
            instrument_token=0,
            tradingsymbol=symbol,
            underlying=symbol,
            strike=0.0,
            option_type=cast(OptionType, None),
            expiry=proposal_date,
            lot_size=1,
        )

        proposal = TradeProposal(
            strategy=self.strategy_name,
            underlying=symbol,
            expiry=proposal_date,
            thesis="Cash-stock swing trend-following entry.",
            legs=[
                Leg(
                    instrument=resolved_instrument,
                    side=OrderSide.BUY,
                    lots=1,
                    entry_price=entry,
                )
            ],
            entry_limit_price=entry,
            target_price=target,
            stop_loss_price=stop,
            expected_move_points=None,
            metadata={
                "signal": signal,
                "time_stop_days": self.signal_settings.time_stop_days,
            },
        )
        logger.info(
            "Cash stock swing proposal emitted symbol=%s entry=%.2f stop=%.2f target=%.2f",
            symbol,
            entry,
            stop,
            target,
        )
        return proposal, gates
