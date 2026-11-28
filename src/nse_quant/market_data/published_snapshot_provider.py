"""Validated reconstruction of current chain batches from published market-state snapshots."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

from nse_quant.core.models import ChainSnapshot


class PublishedMarketStateError(ValueError):
    """Published capture observation cannot be used as a chain input."""


def _aware_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise PublishedMarketStateError(f"invalid_snapshot_timestamp:{field}")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise PublishedMarketStateError(f"invalid_snapshot_timestamp:{field}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise PublishedMarketStateError(f"timezone_required:{field}")
    return parsed.astimezone(UTC)


class PublishedMarketStateProvider:
    """Expose the exact current option-chain batch carried by a published snapshot.

    This adapter is deliberately read-only. It does not open DuckDB, fetch from
    Kite, repair incomplete capture state, or assert decision eligibility.
    The caller must validate snapshot freshness and its referenced history
    manifest before calling update().
    """

    def __init__(self, *, required_expiries: int) -> None:
        if isinstance(required_expiries, bool) or not isinstance(required_expiries, int) or required_expiries < 1:
            raise ValueError("required_expiries must be a positive integer")
        self.required_expiries = required_expiries
        self._symbol: str | None = None
        self._spot_token: int | None = None
        self._source_ts: datetime | None = None
        self._snapshot: ChainSnapshot | None = None

    def update(self, payload: dict[str, Any]) -> None:
        """Validate and atomically replace the in-memory current chain batch."""
        if payload.get("complete") is not True:
            raise PublishedMarketStateError("capture_observation_snapshot_incomplete")
        if payload.get("artifact_scope") != "live_capture_observation":
            raise PublishedMarketStateError("unsupported_market_state_artifact_scope")
        if payload.get("decision_eligibility_asserted") is not False:
            raise PublishedMarketStateError("decision_eligibility_must_remain_false")

        capture = payload.get("capture")
        if not isinstance(capture, dict):
            raise PublishedMarketStateError("snapshot_capture_metadata_missing")
        symbol = capture.get("symbol")
        spot_token = capture.get("spot_instrument_token")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PublishedMarketStateError("snapshot_symbol_missing")
        if isinstance(spot_token, bool) or not isinstance(spot_token, int) or spot_token <= 0:
            raise PublishedMarketStateError("snapshot_spot_instrument_token_invalid")

        completeness = payload.get("completeness")
        if not isinstance(completeness, dict) or completeness.get("complete") is not True:
            raise PublishedMarketStateError("snapshot_completeness_not_asserted")
        component_metadata: dict[str, dict[str, Any]] = {}
        for section in ("chain", "option_features", "spot"):
            item = completeness.get(section)
            if not isinstance(item, dict) or item.get("complete") is not True:
                raise PublishedMarketStateError(f"snapshot_component_incomplete:{section}")
            component_metadata[section] = item

        source_ts = _aware_timestamp(payload.get("source_ts"), "source_ts")
        if self._source_ts is not None and source_ts < self._source_ts:
            raise PublishedMarketStateError("snapshot_source_watermark_regressed")

        option_features = payload.get("option_features")
        if not isinstance(option_features, dict) or option_features.get("underlying") != symbol:
            raise PublishedMarketStateError("snapshot_option_features_missing_or_mismatched")
        if _aware_timestamp(option_features.get("ts"), "option_features.ts") != source_ts:
            raise PublishedMarketStateError("snapshot_option_features_timestamp_mismatch")

        spot_payload = payload.get("spot")
        if not isinstance(spot_payload, dict):
            raise PublishedMarketStateError("snapshot_spot_payload_missing")
        latest_tick = spot_payload.get("latest_tick")
        latest_feature = spot_payload.get("latest_feature")
        if not isinstance(latest_tick, dict) or not isinstance(latest_feature, dict):
            raise PublishedMarketStateError("snapshot_spot_payload_incomplete")
        if latest_tick.get("instrument_token") != spot_token:
            raise PublishedMarketStateError("snapshot_spot_token_mismatch")
        max_age_seconds = capture.get("max_age_seconds")
        if (
            isinstance(max_age_seconds, bool)
            or not isinstance(max_age_seconds, (int, float))
            or not math.isfinite(max_age_seconds)
            or max_age_seconds <= 0
        ):
            raise PublishedMarketStateError("snapshot_max_age_policy_invalid")
        tick_timestamp_value = (
            latest_tick.get("exchange_ts")
            or latest_tick.get("trade_ts")
            or latest_tick.get("received_at")
        )
        tick_timestamp = _aware_timestamp(tick_timestamp_value, "spot_tick.ts")
        tick_age_seconds = (source_ts - tick_timestamp).total_seconds()
        spot_ltp = latest_tick.get("ltp")
        feature_close = latest_feature.get("close")
        if (
            not isinstance(spot_ltp, (int, float))
            or not math.isfinite(spot_ltp)
            or spot_ltp <= 0
            or not isinstance(feature_close, (int, float))
            or not math.isfinite(feature_close)
            or feature_close <= 0
        ):
            raise PublishedMarketStateError("snapshot_spot_price_invalid")
        if latest_feature.get("symbol") != symbol:
            raise PublishedMarketStateError("snapshot_spot_feature_symbol_mismatch")
        feature_ts = _aware_timestamp(latest_feature.get("ts"), "spot_feature.ts")
        refreshed_at = _aware_timestamp(latest_feature.get("refreshed_at"), "spot_feature.refreshed_at")
        if feature_ts > source_ts or refreshed_at > source_ts:
            raise PublishedMarketStateError("snapshot_spot_feature_from_future")
        feature_age_seconds = (source_ts - refreshed_at).total_seconds()
        if (
            tick_age_seconds < 0
            or tick_age_seconds > max_age_seconds
            or feature_age_seconds < 0
            or feature_age_seconds > max_age_seconds
        ):
            raise PublishedMarketStateError("snapshot_spot_component_stale")

        raw_snapshots = payload.get("option_chain")
        if not isinstance(raw_snapshots, list) or not raw_snapshots:
            raise PublishedMarketStateError("snapshot_option_chain_missing")

        try:
            snapshots = [ChainSnapshot.model_validate(item) for item in raw_snapshots]
        except (TypeError, ValueError) as exc:
            raise PublishedMarketStateError("snapshot_option_chain_invalid") from exc

        expiries = {snapshot.expiry for snapshot in snapshots}
        if len(expiries) < self.required_expiries:
            raise PublishedMarketStateError("snapshot_option_chain_expiry_coverage_insufficient")
        if len(expiries) != len(snapshots):
            raise PublishedMarketStateError("snapshot_option_chain_duplicate_expiry")

        chain_metadata = component_metadata["chain"]
        declared_expiries = chain_metadata.get("expiry_count")
        declared_quotes = chain_metadata.get("quote_count")
        if (
            isinstance(declared_expiries, bool)
            or not isinstance(declared_expiries, int)
            or declared_expiries != len(expiries)
            or isinstance(declared_quotes, bool)
            or not isinstance(declared_quotes, int)
        ):
            raise PublishedMarketStateError("snapshot_option_chain_manifest_mismatch")

        first = snapshots[0]
        tokens: set[int] = set()
        quotes = []
        for snapshot in snapshots:
            if snapshot.underlying != symbol:
                raise PublishedMarketStateError("snapshot_option_chain_symbol_mismatch")
            if snapshot.ts.astimezone(UTC) != source_ts:
                raise PublishedMarketStateError("snapshot_option_chain_timestamp_mismatch")
            if not math.isfinite(snapshot.spot) or snapshot.spot <= 0:
                raise PublishedMarketStateError("snapshot_option_chain_spot_invalid")
            if snapshot.spot != first.spot:
                raise PublishedMarketStateError("snapshot_option_chain_spot_mismatch")
            for quote in snapshot.quotes:
                if quote.instrument.underlying != symbol or quote.instrument.expiry != snapshot.expiry:
                    raise PublishedMarketStateError("snapshot_option_quote_instrument_mismatch")
                if (
                    isinstance(quote.instrument_token, bool)
                    or not isinstance(quote.instrument_token, int)
                    or quote.instrument_token <= 0
                ):
                    raise PublishedMarketStateError("snapshot_option_quote_token_invalid")
                if quote.instrument_token != quote.instrument.instrument_token:
                    raise PublishedMarketStateError("snapshot_option_quote_token_mismatch")
                if quote.instrument_token in tokens:
                    raise PublishedMarketStateError("snapshot_option_chain_duplicate_instrument")
                tokens.add(quote.instrument_token)
                quotes.append(quote)

        if not quotes:
            raise PublishedMarketStateError("snapshot_option_chain_has_no_quotes")
        if len(quotes) != declared_quotes:
            raise PublishedMarketStateError("snapshot_option_chain_manifest_mismatch")

        combined = first.model_copy(
            update={
                "expiry": min(expiries),
                "quotes": quotes,
            },
            deep=True,
        )
        # Commit state only after every contract check has passed.
        self._symbol = symbol
        self._spot_token = spot_token
        self._source_ts = source_ts
        self._snapshot = combined

    @property
    def source_ts(self) -> datetime:
        if self._source_ts is None:
            raise PublishedMarketStateError("no_published_market_state_loaded")
        return self._source_ts

    def resolve_spot_instrument_token(self, symbol: str) -> int:
        if self._symbol is None or self._spot_token is None:
            raise PublishedMarketStateError("no_published_market_state_loaded")
        if symbol != self._symbol:
            raise PublishedMarketStateError("snapshot_symbol_mismatch")
        return self._spot_token

    def get_chain_snapshots(self) -> list[ChainSnapshot]:
        if self._snapshot is None:
            raise PublishedMarketStateError("no_published_market_state_loaded")
        return [self._snapshot.model_copy(deep=True)]
