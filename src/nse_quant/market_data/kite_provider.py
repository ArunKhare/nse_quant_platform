"""Kite REST provider. Multi-expiry acquisition requires 90-day coverage."""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import uuid4

from nse_quant.core.constants import IST
from nse_quant.core.models import ChainSnapshot, Instrument
from nse_quant.core.settings import (
    KiteAcquisitionSettings,
    ProviderAcquisitionSettings,
    get_settings,
)
from nse_quant.market_data import chain
from nse_quant.market_data.acquisition import (
    get_shared_kite_historical_request_pacer,
    get_shared_provider_request_limiter,
)
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp
from nse_quant.market_data.provider_registry import ProviderCapability, kite_market_data_capabilities

logger = logging.getLogger(__name__)


class InstrumentResolutionError(ValueError):
    """Raised when an underlying cannot be resolved to a Kite instrument."""


class NoListedFutureError(InstrumentResolutionError):
    """Raised when a canonical underlying has no unexpired listed future."""


class KiteMarketDataProvider:
    def __init__(self, kite: Any, underlying: str | None = None) -> None:
        self.settings = get_settings()
        self._provider_id = "kite"
        market_data_settings = getattr(self.settings, "market_data", None)
        configured_intervals = getattr(getattr(market_data_settings, "kite", None), "candle_intervals", {})
        acquisition_settings = getattr(market_data_settings, "acquisition", None) or ProviderAcquisitionSettings()
        kite_acquisition_settings = getattr(market_data_settings, "kite", None) or KiteAcquisitionSettings()

        self._capabilities = kite_market_data_capabilities(tuple(sorted(configured_intervals)))
        self.kite = kite
        self._request_limiter = get_shared_provider_request_limiter(acquisition_settings.max_in_flight_requests)
        self._historical_request_pacer = get_shared_kite_historical_request_pacer(
            kite_acquisition_settings.historical_request_min_interval_seconds
        )
        self.underlying = underlying or self.settings.universe.underlying
        self._instruments: list[dict[str, Any]] | None = None
        self._instrument_cache: dict[str, list[dict[str, Any]]] = {}

        index_symbols = getattr(market_data_settings, "index_symbols", ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"))
        equity_symbols = getattr(market_data_settings, "equity", ())
        self._index_symbols: frozenset[str] = frozenset(index_symbols)
        self._equity_symbols: frozenset[str] = frozenset(equity_symbols)
        self._universe_symbols: frozenset[str] = self._index_symbols | self._equity_symbols

    @property
    def provider_id(self) -> str:
        """Stable source identifier used by the market-data provider registry."""
        return self._provider_id

    @property
    def capabilities(self) -> tuple[ProviderCapability, ...]:
        """Capabilities implemented by this adapter under current settings."""
        return self._capabilities

    def _is_index(self, symbol: str) -> bool:
        return symbol in self._index_symbols

    def _load_nse_instruments(self) -> list[dict[str, Any]]:
        if "NSE" not in self._instrument_cache:
            with self._request_limiter:
                instruments = self.kite.instruments("NSE")
            self._instrument_cache["NSE"] = instruments
            logger.info("Loaded NSE instrument catalog count=%d", len(instruments))
        return self._instrument_cache["NSE"]

    def _load_nfo_instruments(self) -> list[dict[str, Any]]:
        if self._instruments is None:
            self.refresh_instruments()
        assert self._instruments is not None
        return self._instruments

    def refresh_instruments(self) -> None:
        """Load and cache NFO instruments."""
        with self._request_limiter:
            instruments = self.kite.instruments("NFO")
        self._instruments = instruments
        logger.info("Loaded NFO instrument catalog count=%d", len(instruments))

    @staticmethod
    def _parse_expiry(raw_expiry: Any, symbol: str) -> date:
        if isinstance(raw_expiry, datetime):
            return raw_expiry.date()
        if isinstance(raw_expiry, date):
            return raw_expiry
        if isinstance(raw_expiry, str):
            try:
                return date.fromisoformat(raw_expiry[:10])
            except ValueError as exc:
                raise InstrumentResolutionError(f"Invalid Kite futures expiry for {symbol!r}") from exc
        raise InstrumentResolutionError(f"Invalid Kite futures expiry for {symbol!r}")

    @staticmethod
    def _extract_option_ticks(
        raw_quotes: dict[str, Any],
        option_instruments: list[Instrument],
        received_at: datetime,
    ) -> dict[int, dict[str, Any]]:
        ticks: dict[int, dict[str, Any]] = {}
        for instrument in option_instruments:
            quote = raw_quotes.get(f"NFO:{instrument.tradingsymbol}", {})
            depth = quote.get("depth") or {}
            ticks[instrument.instrument_token] = {
                "ltp": quote.get("last_price"),
                "bid": (depth.get("buy") or [{}])[0].get("price"),
                "ask": (depth.get("sell") or [{}])[0].get("price"),
                "volume": quote.get("volume"),
                "oi": quote.get("oi"),
                "exchange_ts": normalize_kite_rest_timestamp(quote.get("timestamp"), field="timestamp"),
                "trade_ts": normalize_kite_rest_timestamp(quote.get("last_trade_time"), field="last_trade_time"),
                "received_at": received_at,
            }
        return ticks

    def _resolve_index_token(self, symbol: str) -> int:
        market_data = self.settings.market_data
        override = market_data.kite.instruments.index_instrument_tokens.get(symbol)
        if override:
            return int(override)
        index_tradingsymbol = market_data.kite.instruments.index_instrument_symbols.get(symbol)
        if not index_tradingsymbol:
            raise InstrumentResolutionError(f"No Kite index tradingsymbol configured for underlying {symbol!r}")
        matches = [
            row
            for row in self._load_nse_instruments()
            if row.get("exchange") == "NSE"
            and row.get("segment") == "INDICES"
            and row.get("tradingsymbol") == index_tradingsymbol
        ]
        if len(matches) != 1:
            raise InstrumentResolutionError(
                f"Expected one NSE INDICES instrument for {symbol!r} ({index_tradingsymbol!r}), found {len(matches)}"
            )
        return int(matches[0]["instrument_token"])

    def _resolve_equity_token(self, symbol: str) -> int:
        market_data = self.settings.market_data
        if symbol not in self._equity_symbols:
            raise InstrumentResolutionError(f"Equity {symbol!r} is not in the configured canonical market universe")
        provider_symbol = market_data.kite.instruments.equity_instrument_symbols.get(symbol)
        if not provider_symbol:
            raise InstrumentResolutionError(f"No Kite equity trading-symbol mapping configured for {symbol!r}")
        matches = [
            row
            for row in self._load_nse_instruments()
            if row.get("exchange") == "NSE"
            and row.get("instrument_type") == "EQ"
            and row.get("segment") != "INDICES"
            and row.get("tradingsymbol") == provider_symbol
        ]
        if len(matches) != 1:
            raise InstrumentResolutionError(
                f"Expected one NSE EQ instrument for {symbol!r} ({provider_symbol!r}), found {len(matches)}"
            )
        return int(matches[0]["instrument_token"])

    def resolve_nearest_future_token(self, symbol: str, *, as_of: date | None = None) -> int:
        """Resolve the nearest listed NFO future for one canonical underlying."""
        market_data = self.settings.market_data
        if symbol not in self._universe_symbols:
            raise InstrumentResolutionError(f"Underlying {symbol!r} is not in the configured canonical market universe")
        provider_name = (
            symbol
            if symbol in self._index_symbols
            else market_data.kite.instruments.equity_instrument_symbols.get(symbol)
        )
        if not provider_name:
            raise InstrumentResolutionError(f"No Kite NFO underlying mapping configured for {symbol!r}")

        current_date = as_of or datetime.now(IST).date()
        candidates: list[tuple[date, int]] = []
        for row in self._load_nfo_instruments():
            if row.get("instrument_type") != "FUT" or row.get("name") != provider_name:
                continue
            expiry = self._parse_expiry(row.get("expiry"), symbol)
            if expiry < current_date:
                continue
            token = row.get("instrument_token")
            if isinstance(token, bool) or not isinstance(token, int) or token <= 0:
                raise InstrumentResolutionError(f"Invalid Kite futures token for {symbol!r}")
            candidates.append((expiry, token))

        if not candidates:
            raise NoListedFutureError(f"No unexpired Kite future listed for {symbol!r}")
        nearest_expiry = min(expiry for expiry, _ in candidates)
        nearest = [token for expiry, token in candidates if expiry == nearest_expiry]
        if len(nearest) != 1:
            raise InstrumentResolutionError(
                f"Expected one nearest Kite future for {symbol!r} expiring {nearest_expiry}, found {len(nearest)}"
            )
        return nearest[0]

    def resolve_future_instrument_ref(self, symbol: str, token: int) -> str:
        """Resolve a provider token to its canonical underlying, expiry and contract identity."""
        market_data = self.settings.market_data
        if symbol not in self._universe_symbols:
            raise InstrumentResolutionError(f"Underlying {symbol!r} is not in the configured canonical market universe")
        provider_name = (
            symbol
            if symbol in self._index_symbols
            else market_data.kite.instruments.equity_instrument_symbols.get(symbol)
        )
        if not provider_name or type(token) is not int or token <= 0:
            raise InstrumentResolutionError(f"Invalid Kite futures identity for {symbol!r}")

        matches = [
            row
            for row in self._load_nfo_instruments()
            if row.get("instrument_type") == "FUT"
            and row.get("name") == provider_name
            and row.get("instrument_token") == token
        ]
        if len(matches) != 1:
            raise InstrumentResolutionError(
                f"Expected one Kite futures identity for {symbol!r}/{token}, found {len(matches)}"
            )
        expiry = self._parse_expiry(matches[0].get("expiry"), symbol)
        return f"NFO:{symbol}:FUT:{expiry.isoformat()}:{token}"

    def resolve_configured_futures(
        self,
        *,
        as_of: date | None = None,
    ) -> tuple[dict[str, int], dict[str, str], dict[str, str]]:
        """Resolve nearest listed futures for the canonical universe."""
        market_data = self.settings.market_data
        symbols = (*market_data.index_symbols, *market_data.equity)
        resolved: dict[str, int] = {}
        unsupported: dict[str, str] = {}
        failures: dict[str, str] = {}
        token_owners: dict[int, str] = {}

        for symbol in symbols:
            try:
                token = self.resolve_nearest_future_token(symbol, as_of=as_of)
            except NoListedFutureError:
                unsupported[symbol] = "NO_LISTED_UNEXPIRED_FUTURE"
                continue
            except InstrumentResolutionError as exc:
                failures[symbol] = str(exc)
                continue
            previous = token_owners.get(token)
            if previous is not None and previous != symbol:
                reason = f"Kite futures token collision: {previous!r} and {symbol!r} both resolve to {token}"
                failures[symbol] = reason
                failures[previous] = reason
                resolved.pop(previous, None)
                continue
            token_owners[token] = symbol
            resolved[symbol] = token

        logger.info(
            "Resolved configured futures resolved=%d unsupported=%d failures=%d",
            len(resolved),
            len(unsupported),
            len(failures),
        )
        if failures:
            logger.error("Futures resolution failures: %s", failures)
        return resolved, unsupported, failures

    def validate_configured_universe_mappings(self) -> None:
        """Validate Kite mapping coverage without imposing Kite requirements on canonical settings."""
        mappings = self.settings.market_data.kite.instruments
        if set(mappings.index_instrument_symbols) != self._index_symbols:
            raise InstrumentResolutionError(
                "Kite index instrument mappings must cover the configured canonical index universe exactly"
            )
        if set(mappings.equity_instrument_symbols) != self._equity_symbols:
            raise InstrumentResolutionError(
                "Kite equity instrument mappings must cover the configured canonical equity universe exactly"
            )
        if not set(mappings.spot_quote_keys).issubset(self._index_symbols):
            raise InstrumentResolutionError(
                "Kite spot quote-key mappings contain symbols outside the canonical index universe"
            )

    def resolve_configured_universe(self) -> dict[str, int]:
        """Resolve every configured canonical instrument and reject token collisions."""
        self.validate_configured_universe_mappings()
        market_data = self.settings.market_data
        resolved: dict[str, int] = {}
        token_owners: dict[int, str] = {}
        for symbol in (*market_data.index_symbols, *market_data.equity):
            token = self.resolve_spot_instrument_token(symbol)
            if token <= 0:
                raise InstrumentResolutionError(f"Invalid Kite instrument token for {symbol!r}")
            previous = token_owners.get(token)
            if previous is not None and previous != symbol:
                raise InstrumentResolutionError(
                    f"Kite instrument token collision: {previous!r} and {symbol!r} both resolve to {token}"
                )
            token_owners[token] = symbol
            resolved[symbol] = token
        logger.info("Resolved configured spot universe count=%d", len(resolved))
        return resolved

    def resolve_spot_instrument_token(self, symbol: str) -> int:
        """Resolve an underlying to its NSE spot instrument token."""
        if self._is_index(symbol):
            return self._resolve_index_token(symbol)
        return self._resolve_equity_token(symbol)

    def get_spot(self) -> float:
        key = self.get_spot_key(self.underlying)
        with self._request_limiter:
            quote = self.kite.quote([key])[key]
        return float(quote["last_price"])

    def get_spot_key(self, symbol: str) -> str:
        market_data = self.settings.market_data
        configured = market_data.kite.instruments.spot_quote_keys.get(symbol)
        if configured:
            return configured
        if self._is_index(symbol):
            raise InstrumentResolutionError(f"No Kite spot quote-key mapping configured for index {symbol!r}")
        if symbol not in self._equity_symbols:
            raise InstrumentResolutionError(f"Equity {symbol!r} is not in the configured canonical market universe")
        provider_symbol = market_data.kite.instruments.equity_instrument_symbols.get(symbol)
        if not provider_symbol:
            raise InstrumentResolutionError(f"No Kite equity trading-symbol mapping configured for {symbol!r}")
        return f"NSE:{provider_symbol}"

    def get_chain_snapshot(self, expiry: date | None = None) -> ChainSnapshot:
        candidate_instruments = [
            row
            for row in self._load_nfo_instruments()
            if row.get("instrument_type") in {"CE", "PE"} and row.get("name") == self.underlying
        ]
        spot = self.get_spot()
        expiry_date, option_instruments = chain.discover_chain(
            candidate_instruments,
            self.underlying,
            spot,
            expiry,
            self.settings.universe.strikes_per_side,
        )
        with self._request_limiter:
            raw = self.kite.quote([f"NFO:{instrument.tradingsymbol}" for instrument in option_instruments])
        received_at = datetime.now(UTC)
        ticks = self._extract_option_ticks(raw, option_instruments, received_at)
        logger.debug(
            "Acquired chain snapshot underlying=%s expiry=%s quotes=%d spot=%.2f",
            self.underlying,
            expiry_date.isoformat(),
            len(option_instruments),
            spot,
        )
        return chain.build_snapshot(
            self.underlying,
            spot,
            expiry_date,
            option_instruments,
            ticks,
            now=received_at,
        )

    def get_chain_snapshots(self, *, horizon_days: int | None = None) -> list[ChainSnapshot]:
        """Acquire all expiries through the first listing strictly beyond horizon."""
        if horizon_days is None:
            horizon_days = self.settings.analytics.capture_horizon_days
        if isinstance(horizon_days, bool) or not isinstance(horizon_days, int) or horizon_days < 90:
            raise ValueError("capture horizon_days must be an integer >= 90")

        as_of = datetime.now(IST).date()
        candidate_instruments = [
            row
            for row in self._load_nfo_instruments()
            if row.get("instrument_type") in {"CE", "PE"} and row.get("name") == self.underlying
        ]
        spot = self.get_spot()
        chains = chain.discover_chain_for_horizon(
            instruments=candidate_instruments,
            underlying=self.underlying,
            spot=spot,
            as_of=as_of,
            horizon_days=horizon_days,
            strikes_per_side=self.settings.universe.strikes_per_side,
        )
        acquisition_id = uuid4().hex
        snapshots: list[ChainSnapshot] = []
        for expiry, option_instruments in chains:
            with self._request_limiter:
                raw = self.kite.quote([f"NFO:{instrument.tradingsymbol}" for instrument in option_instruments])
            received_at = datetime.now(UTC)
            ticks = self._extract_option_ticks(raw, option_instruments, received_at)
            snapshots.append(
                chain.build_snapshot(
                    self.underlying,
                    spot,
                    expiry,
                    option_instruments,
                    ticks,
                    now=received_at,
                    acquisition_id=acquisition_id,
                )
            )
        logger.info(
            "Acquired multi-expiry chain snapshots underlying=%s horizon_days=%d expiries=%d acquisition_id=%s",
            self.underlying,
            horizon_days,
            len(snapshots),
            acquisition_id,
        )
        return snapshots

    def get_historical_candles(
        self,
        symbol: str,
        interval: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> list[dict[str, Any]]:
        """Fetch historical spot candles for an index or equity underlying."""
        kite_interval = self._resolve_kite_interval(interval)
        instrument_token = self.resolve_spot_instrument_token(symbol)
        from_ist = from_dt.replace(tzinfo=IST) if from_dt.tzinfo is None else from_dt.astimezone(IST)
        to_ist = to_dt.replace(tzinfo=IST) if to_dt.tzinfo is None else to_dt.astimezone(IST)
        if to_ist < from_ist:
            raise ValueError("historical_candle_range_invalid")

        max_days = (
            self.settings.market_data.kite.historical_day_chunk_days
            if interval == "day"
            else self.settings.market_data.kite.historical_1m_chunk_days
        )
        end_exclusive = to_ist + timedelta(microseconds=1)
        cursor = from_ist
        raw: list[dict[str, Any]] = []
        chunks = 0
        while cursor < end_exclusive:
            chunk_end_exclusive = min(cursor + timedelta(days=max_days), end_exclusive)
            request_end = chunk_end_exclusive - timedelta(microseconds=1)
            if interval == "day":
                from_date: str | datetime = cursor.date().isoformat()
                to_date: str | datetime = request_end.date().isoformat()
            else:
                from_date = cursor
                to_date = request_end
            with self._request_limiter:
                self._historical_request_pacer.wait()
                chunk: list[dict[str, Any]] = self.kite.historical_data(
                    instrument_token=instrument_token,
                    from_date=from_date,
                    to_date=to_date,
                    interval=kite_interval,
                )
            raw.extend(chunk)
            chunks += 1
            cursor = chunk_end_exclusive

        for candle in raw:
            candle["symbol"] = symbol
            candle["interval"] = interval
            candle["instrument_token"] = instrument_token

        logger.debug(
            "Fetched historical candles symbol=%s interval=%s chunks=%d rows=%d",
            symbol,
            interval,
            chunks,
            len(raw),
        )
        return raw

    def _resolve_kite_interval(self, interval: str) -> str:
        try:
            return self.settings.market_data.kite.candle_intervals[interval].kite_interval
        except KeyError as exc:
            raise ValueError(f"Unsupported candle interval: {interval!r}") from exc
