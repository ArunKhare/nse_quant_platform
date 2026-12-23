"""Feature calculations using centralized settings and canonical primitives."""

from __future__ import annotations

import logging
import math
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime

import numpy as np

from nse_quant.analytics.option_analytics import enrich_quote
from nse_quant.core.calculations import (
    atm_iv as canonical_atm_iv,
)
from nse_quant.core.calculations import (
    classify_intraday_shape as canonical_intraday_shape,
)
from nse_quant.core.calculations import (
    iv_percentile as canonical_iv_percentile,
)
from nse_quant.core.calculations import (
    iv_rank as canonical_iv_rank,
)
from nse_quant.core.calculations import (
    realized_volatility as canonical_realized_volatility,
)
from nse_quant.core.models import (
    ChainSnapshot,
    IntradayShape,
    IVAnalytics,
    MarketFeatures,
    OptionType,
)
from nse_quant.core.settings import settings

logger = logging.getLogger(__name__)

FEATURE_HISTORY_REQUIREMENTS: dict[str, int] = {
    "realized_vol": 21,
    "sma20": 20,
    "sma50": 50,
    "atr14": 15,
    "momentum_5": 6,
}


def required_spot_history_closes() -> int:
    """Return the minimum number of completed closes needed by spot features."""
    return max(FEATURE_HISTORY_REQUIREMENTS.values())


def realized_volatility(
    returns: Iterable[float],
    window: int | None = None,
) -> float | None:
    """Compatibility wrapper; settings supply the default window."""
    return canonical_realized_volatility(
        closes=returns,
        window=window or settings.analytics.rv_window,
    )


def iv_rank(
    current: float,
    history: Iterable[float],
) -> float | None:
    """Compatibility wrapper around the canonical IV-rank primitive."""
    return canonical_iv_rank(
        current_iv=current,
        history=history,
    )


def iv_percentile(
    current: float,
    history: Iterable[float],
) -> float | None:
    """Compatibility wrapper around the canonical IV-percentile primitive."""
    return canonical_iv_percentile(
        current_iv=current,
        history=history,
    )


def classify_intraday_shape(
    spot: float,
    fast: float | None,
    slow: float | None,
    rv: float | None,
) -> IntradayShape:
    """Classify descriptive intraday spot structure; not an institutional regime."""
    return canonical_intraday_shape(
        spot=spot,
        fast_sma=fast,
        slow_sma=slow,
        realized_volatility=rv,
    )


def positioning(
    snapshot: ChainSnapshot,
) -> tuple[int, int, float | None, float | None]:
    call_oi_by_strike: dict[float, int] = defaultdict(int)
    put_oi_by_strike: dict[float, int] = defaultdict(int)
    call_oi = 0
    put_oi = 0

    for q in snapshot.quotes:
        if q.instrument.expiry != snapshot.expiry:
            continue
        oi = q.oi or 0
        if q.instrument.option_type == OptionType.CE:
            call_oi += oi
            call_oi_by_strike[q.instrument.strike] += oi
        elif q.instrument.option_type == OptionType.PE:
            put_oi += oi
            put_oi_by_strike[q.instrument.strike] += oi

    pcr = put_oi / call_oi if call_oi else None
    strikes = sorted(set(call_oi_by_strike) | set(put_oi_by_strike))
    if not strikes:
        return call_oi, put_oi, pcr, None

    call_items = list(call_oi_by_strike.items())
    put_items = list(put_oi_by_strike.items())
    best_loss: float | None = None
    max_pain: float | None = None
    for k in strikes:
        loss = sum((k - s) * oi for s, oi in call_items if k > s) + sum((s - k) * oi for s, oi in put_items if s > k)
        if best_loss is None or loss < best_loss:
            best_loss = loss
            max_pain = k

    return call_oi, put_oi, pcr, max_pain


def liquidity_score(snapshot: ChainSnapshot) -> float:
    scores = [
        0.45 * (1.0 if q.spread_pct is None else max(0.0, 1.0 - q.spread_pct / 0.05))
        + 0.35 * min((q.oi or 0) / 100000, 1.0)
        + 0.20 * min((q.volume or 0) / 5000, 1.0)
        for q in snapshot.quotes
        if q.instrument.expiry == snapshot.expiry
    ]
    return float(sum(scores) / len(scores)) if scores else 0.0


def build_features(
    snapshot: ChainSnapshot,
    iv_history: Iterable[float] = (),
    close_history: Iterable[float] = (),
    now: datetime | None = None,
) -> MarketFeatures:
    now = now or snapshot.ts
    rate = settings.analytics.risk_free_rate
    selected_quotes = [q for q in snapshot.quotes if q.instrument.expiry == snapshot.expiry]
    enriched = [enrich_quote(q, snapshot.spot, snapshot.expiry, now, rate) for q in selected_quotes]
    atm = snapshot.atm_strike()

    # Average valid call/put IVs at the ATM strike so a single failed solve
    # cannot overwrite a valid quote on the other side.
    atm_ivs = [
        float(q.iv)
        for q in enriched
        if q.instrument.strike == atm and q.iv is not None and math.isfinite(q.iv) and q.iv > 0
    ]
    iv_by_strike: dict[float, float | None] = {atm: sum(atm_ivs) / len(atm_ivs)} if atm_ivs else {}
    atm_iv = canonical_atm_iv(
        iv_by_strike=iv_by_strike,
        spot=snapshot.spot,
    )
    if atm_iv is None:
        logger.debug(
            "ATM IV unavailable underlying=%s expiry=%s atm=%s",
            snapshot.underlying,
            snapshot.expiry.isoformat(),
            atm,
        )

    call_oi, put_oi, pcr, max_pain = positioning(snapshot)
    closes = list(close_history)
    rv = realized_volatility(closes)
    if rv is not None and rv <= 0:
        rv = None
    spread = atm_iv - rv if atm_iv is not None and rv is not None else None

    calls = {q.instrument.strike: q for q in enriched if q.instrument.option_type == OptionType.CE}
    puts = {q.instrument.strike: q for q in enriched if q.instrument.option_type == OptionType.PE}
    straddle = None
    if atm in calls and atm in puts:
        c = calls[atm].mid or calls[atm].ltp
        p = puts[atm].mid or puts[atm].ltp
        straddle = c + p if c and p else None
    if straddle is None:
        logger.debug(
            "ATM straddle unavailable underlying=%s expiry=%s atm=%s",
            snapshot.underlying,
            snapshot.expiry.isoformat(),
            atm,
        )
    emp = straddle * 0.85 if straddle else None

    fast_window = settings.analytics.sma20_window
    slow_window = settings.analytics.sma50_window
    fast = float(sum(closes[-fast_window:]) / fast_window) if len(closes) >= fast_window else None
    slow = float(sum(closes[-slow_window:]) / slow_window) if len(closes) >= slow_window else None
    momentum = (closes[-1] / closes[-6] - 1.0) if len(closes) >= 6 and closes[-6] > 0 else None

    iv_analytics = build_iv_analytics(atm_iv, iv_history)

    return MarketFeatures(
        ts=now,
        underlying=snapshot.underlying,
        spot=snapshot.spot,
        expiry=snapshot.expiry,
        atm_iv=atm_iv,
        realized_vol=rv,
        iv_rv_spread=spread,
        iv_rank=iv_analytics.iv_rank,
        iv_percentile=iv_analytics.iv_percentile,
        iv_analytics=iv_analytics,
        pcr=pcr,
        total_call_oi=call_oi,
        total_put_oi=put_oi,
        max_pain=max_pain,
        liquidity_score=liquidity_score(snapshot),
        intraday_shape=classify_intraday_shape(snapshot.spot, fast, slow, rv),
        short_momentum=momentum,
        straddle_price=straddle,
        expected_move_pct=(emp / snapshot.spot * 100 if emp and snapshot.spot > 0 else None),
        expected_move_points=emp,
    )


def build_iv_analytics(
    current_iv: float | None,
    history: Iterable[float],
) -> IVAnalytics:
    values = np.asarray(list(history), dtype=float)
    values = values[np.isfinite(values) & (values > 0)]

    if current_iv is None or not np.isfinite(current_iv) or current_iv <= 0 or values.size == 0:
        return IVAnalytics(valid_history_count=int(values.size))

    lo = float(values.min())
    hi = float(values.max())
    rank = canonical_iv_rank(current_iv=current_iv, history=values)

    return IVAnalytics(
        current_iv=current_iv,
        iv_min=lo,
        iv_max=hi,
        valid_history_count=int(values.size),
        iv_rank=rank,
        iv_percentile=canonical_iv_percentile(current_iv=current_iv, history=values),
    )
