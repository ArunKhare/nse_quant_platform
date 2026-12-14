"""Typed global settings with precedence: environment > .env > YAML > defaults."""

from __future__ import annotations

import os
import re
from datetime import date as Date
from datetime import time
from enum import StrEnum
from pathlib import Path
from typing import Any, Self, cast

import yaml
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from nse_quant.core.evidence import EvidenceMode
from nse_quant.core.regime_registry import IRON_CONDOR_REGIMES, REGIMES, validate_regime_labels
from nse_quant.core.s2_input_settings import IndiaVixInputSettings

CONFIG_DIR = Path("config")
SETTINGS_YAML = CONFIG_DIR / "settings.yaml"


class StrictSettingsModel(BaseModel):
    """Base for YAML-backed models: reject unknown configuration keys."""

    model_config = ConfigDict(extra="forbid")


class SafetySettings(StrictSettingsModel):
    dry_run: bool = True
    trading_enabled: bool = False
    paper_trading: bool = True
    allowed_strategies: list[str] = Field(default_factory=lambda: ["iron_condor_monitor"])


class UniverseSettings(StrictSettingsModel):
    underlying: str = "NIFTY"
    strikes_per_side: int = 10


class RuntimeSettings(StrictSettingsModel):
    stale_seconds: float = 300.0
    loop_interval_seconds: int = 15
    market_closed_wait_seconds: int = 60
    enforce_market_hours: bool = True
    allow_out_of_hours_testing: bool = False


class StorageSettings(StrictSettingsModel):
    # Transitional legacy monolithic DB path. New operational writers must use
    # the charter-owned named-store factories instead.
    db_path: Path = Path("data/nse_quant.duckdb")
    parquet_dir: Path = Path("data/parquet")
    dashboard_host: str = "127.0.0.1"
    dashboard_port: int = 8050
    db_memory_limit: str = "512MB"
    db_threads: int = 2


class RedisSettings(StrictSettingsModel):
    """Optional Redis process-liveness telemetry and read-only health inspection."""

    enabled: bool = True
    heartbeat_ttl_seconds: int = Field(default=90, ge=15, le=86_400, strict=True)
    heartbeat_ttl_multiplier: int = Field(default=3, ge=1, le=10, strict=True)
    connect_timeout_seconds: float = Field(default=1.0, gt=0, le=30)
    socket_timeout_seconds: float = Field(default=1.0, gt=0, le=30)
    health_check_interval_seconds: int = Field(default=15, ge=1, le=3600, strict=True)
    retry_initial_seconds: float = Field(default=1.0, gt=0, le=60)
    retry_max_seconds: float = Field(default=30.0, gt=0, le=300)
    worker_join_timeout_seconds: float = Field(default=3.0, gt=0, le=30)
    health_max_age_seconds: float = Field(default=45.0, gt=0, le=3600)
    health_scan_count: int = Field(default=100, ge=1, le=10_000, strict=True)
    health_max_records: int = Field(default=1000, ge=1, le=100_000, strict=True)

    @field_validator(
        "heartbeat_ttl_seconds",
        "heartbeat_ttl_multiplier",
        "health_check_interval_seconds",
        "health_scan_count",
        "health_max_records",
        mode="before",
    )
    @classmethod
    def parse_integer_overrides(cls, value: object) -> object:
        if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
            return int(value)
        if type(value) is not int:
            raise ValueError("redis_integer_settings_must_be_canonical_integers")
        return value

    @model_validator(mode="after")
    def validate_retry_bounds(self) -> Self:
        if self.retry_max_seconds < self.retry_initial_seconds:
            raise ValueError("redis.retry_max_seconds_must_be_at_least_retry_initial_seconds")
        return self


class DecisionEventTransportSettings(StrictSettingsModel):
    """Authenticated loopback TCP event channel shared by capture and paper processes."""

    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = Field(default=8767, ge=1024, le=65535, strict=True)
    token: str | None = Field(default=None, repr=False)
    max_queue_size: int = Field(default=8192, ge=1, le=100_000, strict=True)

    @field_validator("host")
    @classmethod
    def validate_loopback_host(cls, value: str) -> str:
        if value != "127.0.0.1":
            raise ValueError("decision_event_transport_must_bind_to_loopback")
        return value

    @field_validator("token")
    @classmethod
    def validate_token(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[A-Za-z0-9_-]{43}", value) is None:
            raise ValueError("decision_event_transport_token_must_be_32_byte_urlsafe_token")
        return value

    @model_validator(mode="after")
    def require_token_when_enabled(self) -> Self:
        if self.enabled and not self.token:
            raise ValueError("decision_event_transport_enabled_requires_DECISION_EVENT_TRANSPORT__TOKEN")
        return self


class QuackSettings(StrictSettingsModel):
    """Optional, loopback-only Quack transport for immutable market-state snapshots."""

    enabled: bool = False
    port: int = Field(default=8765, ge=1024, le=65535, strict=True)
    memory_limit: str = "512MB"
    threads: int = Field(default=2, ge=1, le=32, strict=True)
    max_age_seconds: float = Field(default=60.0, gt=0)
    token: str | None = Field(default=None, repr=False)

    @field_validator("memory_limit")
    @classmethod
    def validate_memory_limit(cls, value: str) -> str:
        if re.fullmatch(r"[1-9][0-9]*(?:MB|GB)", value) is None:
            raise ValueError("quack_memory_limit_must_be_bounded_MB_or_GB")
        return value

    @field_validator("token")
    @classmethod
    def validate_token(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[A-Za-z0-9_-]{43}", value) is None:
            raise ValueError("quack_token_must_be_32_byte_urlsafe_token")
        return value

    @model_validator(mode="after")
    def require_token_when_enabled(self) -> Self:
        if self.enabled and not self.token:
            raise ValueError("quack_enabled_requires_QUACK__TOKEN")
        return self


class NativeSurfaceQuackSettings(StrictSettingsModel):
    """Authenticated loopback transport for the owner-published native IV30 receipt."""

    enabled: bool = False
    port: int = Field(default=8766, ge=1024, le=65535, strict=True)
    memory_limit: str = "512MB"
    threads: int = Field(default=2, ge=1, le=32, strict=True)
    max_age_seconds: float = Field(default=300.0, gt=0)
    token: str | None = Field(default=None, repr=False)

    @field_validator("memory_limit")
    @classmethod
    def validate_memory_limit(cls, value: str) -> str:
        if re.fullmatch(r"[1-9][0-9]*(?:MB|GB)", value) is None:
            raise ValueError("native_surface_quack_memory_limit_must_be_bounded_MB_or_GB")
        return value

    @field_validator("token")
    @classmethod
    def validate_token(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[A-Za-z0-9_-]{43}", value) is None:
            raise ValueError("native_surface_quack_token_must_be_32_byte_urlsafe_token")
        return value

    @model_validator(mode="after")
    def require_token_when_enabled(self) -> Self:
        if self.enabled and not self.token:
            raise ValueError("native_surface_quack_enabled_requires_NATIVE_SURFACE_QUACK__TOKEN")
        return self


class NativeIV30Settings(StrictSettingsModel):
    """Exact immutable native Black-76 surface pin used by the VRP hard gate."""

    observation_id: str | None = None
    expected_sha256: str | None = None

    @field_validator("observation_id", "expected_sha256")
    @classmethod
    def validate_pin(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise ValueError("native_iv30_pins_must_be_lowercase_sha256")
        return value

    @model_validator(mode="after")
    def require_complete_pin_pair(self) -> Self:
        if (self.observation_id is None) != (self.expected_sha256 is None):
            raise ValueError("native_iv30_observation_id_and_expected_sha256_must_be_configured_together")
        return self


class AnalyticsSettings(StrictSettingsModel):
    risk_free_rate: float = 0.07
    rv_window: int = 20
    iv_history_limit: int = 250
    min_iv_rank: float = 40
    min_iv_rv_spread: float = 0.02
    max_expected_move_buffer: float = 1.15
    min_iv_history_observations: int = 30
    allow_iv_rank_cold_start: bool = True
    # Minimum persisted completeness, not the acquisition limit.
    expiries_per_snapshot: int = 2
    capture_horizon_days: int = Field(default=90, ge=90, strict=True)

    sma20_window: int = 20
    sma50_window: int = 50
    atr14_window: int = 14

    @model_validator(mode="after")
    def validate_analytics(self) -> Self:
        if self.min_iv_history_observations < 1:
            raise ValueError("min_iv_history_observations must be >= 1")

        if self.iv_history_limit < self.min_iv_history_observations:
            raise ValueError("iv_history_limit must be >= min_iv_history_observations")

        return self

    @model_validator(mode="after")
    def validate_feature_windows(self) -> Self:
        if self.sma20_window >= self.sma50_window:
            raise ValueError("sma20_window must be smaller than sma50_window")

        if self.sma50_window < 2:
            raise ValueError("sma50_window must be at least 2")

        if self.atr14_window < 2:
            raise ValueError("atr14_window must be at least 2")

        return self


class RegimePolicySettings(StrictSettingsModel):
    allowed_regimes: list[str] = Field(default_factory=list)
    blocked_regimes: list[str] = Field(default_factory=list)
    require_iv_rank_available: bool = True


class StrategyRiskSettings(StrictSettingsModel):
    max_lots_per_order: int = 2
    max_open_positions: int = 1
    max_daily_loss: float = 25_000
    max_loss_per_trade: float = Field(default=25_000, gt=0)
    max_notional_exposure: float = 2_000_000
    max_spread_pct: float = 0.03


class StrategyExitSettings(StrictSettingsModel):
    profit_target_pct: float = Field(default=50.0, gt=0, lt=100)
    stop_loss_credit_multiple: float = Field(default=2.0, ge=2.0, le=2.5)
    time_stop_days: int = Field(default=21, ge=1, le=45)
    data_quality_max_age_seconds: int = 30
    expected_move_violation_buffer: float = 1.25


class StrategyProfileSettings(StrictSettingsModel):
    enabled: bool = False
    strategy_type: str
    underlyings: list[str] = Field(default_factory=lambda: ["NIFTY"])
    min_iv_rank: float | None = None
    regime_policy: RegimePolicySettings = Field(default_factory=RegimePolicySettings)
    risk: StrategyRiskSettings = Field(default_factory=StrategyRiskSettings)
    exits: StrategyExitSettings = Field(default_factory=StrategyExitSettings)


class StrategyTimingFilterSettings(StrictSettingsModel):
    enabled: bool = True
    mode: EvidenceMode = EvidenceMode.OBSERVATION
    min_trend_strength: float = Field(default=0.0005, ge=0.0)
    required_timeframes: list[str] = Field(
        default_factory=lambda: ["15m", "60m"],
        min_length=1,
    )


class StrategyVrpGateSettings(StrictSettingsModel):
    """Mandatory iron-condor variance-risk-premium entry gate (charter section 7).

    There is deliberately no ``enabled`` flag: a non-passing or unavailable VRP
    always blocks a new iron-condor entry.
    """

    minimum_vrp: float = 0.0
    rv_window_days: int = Field(default=20, ge=5, le=252)
    # Stale-data guardrail: the latest completed daily close must be at most
    # this many calendar days before the session, else VRP is unavailable.
    max_daily_close_age_days: int = Field(default=5, ge=1, le=30)


class IronCondorProfileSettings(StrategyProfileSettings):
    strategy_type: str = "iron_condor"
    wing_distance_points: float = 200.0
    min_credit: float = 20.0
    min_days_to_expiry: int = Field(default=25, ge=1, le=90)
    max_days_to_expiry: int = Field(default=40, ge=1, le=90)
    short_delta_min: float = Field(default=0.10, gt=0, lt=0.5)
    short_delta_max: float = Field(default=0.15, gt=0, lt=0.5)
    long_delta_min: float = Field(default=0.05, gt=0, lt=0.5)
    long_delta_max: float = Field(default=0.10, gt=0, lt=0.5)
    timing_filter: StrategyTimingFilterSettings = Field(default_factory=StrategyTimingFilterSettings)
    vrp_gate: StrategyVrpGateSettings = Field(default_factory=StrategyVrpGateSettings)

    @model_validator(mode="after")
    def validate_iron_condor_construction(self) -> Self:
        if self.min_days_to_expiry > self.max_days_to_expiry:
            raise ValueError("iron_condor_min_days_to_expiry_exceeds_maximum")
        if self.short_delta_min > self.short_delta_max:
            raise ValueError("iron_condor_short_delta_range_invalid")
        if self.long_delta_min > self.long_delta_max:
            raise ValueError("iron_condor_long_delta_range_invalid")
        if self.long_delta_max > self.short_delta_min:
            raise ValueError("iron_condor_protective_delta_band_overlaps_short_delta_band")
        return self


STRATEGY_PROFILE_TYPES: dict[str, type[StrategyProfileSettings]] = {
    "iron_condor": IronCondorProfileSettings,
}


class RiskSettings(StrictSettingsModel):
    max_lots_per_order: int = 2
    max_open_positions: int = 3
    max_notional_exposure: float = 2_000_000
    max_daily_loss: float = 25_000
    max_portfolio_delta: float = 100
    max_portfolio_vega: float = 5_000
    max_portfolio_gamma: float = 0.01
    max_spread_pct: float = 0.03
    min_oi: int = 50_000
    min_volume: int = 500


class ExitSettings(StrictSettingsModel):
    profit_target_pct: float = Field(default=50.0, gt=0, lt=100)
    stop_loss_credit_multiple: float = Field(default=2.0, ge=2.0, le=2.5)
    time_stop_days: int = Field(default=21, ge=1, le=45)
    data_quality_max_age_seconds: int = 30
    expected_move_violation_buffer: float = 1.25


class EventRiskSettings(StrictSettingsModel):
    enabled: bool = False
    block_new_entries: bool = False
    lookahead_minutes: int = 0
    blackout_minutes_before: int = 30
    blackout_minutes_after: int = 30
    high_impact_types: list[str] = Field(default_factory=lambda: ["RBI_POLICY", "FED_POLICY", "UNION_BUDGET"])


class EventReactionSettings(StrictSettingsModel):
    enabled: bool = False
    observation_windows: list[int] = Field(
        default_factory=lambda: [5, 15, 30, 60],
        min_length=1,
    )
    max_reactions: int = Field(default=1000, ge=1)

    @field_validator("observation_windows")
    @classmethod
    def validate_windows(cls, value: list[int]) -> list[int]:
        if any(window <= 0 for window in value):
            raise ValueError("event reaction windows must be positive")
        if len(value) != len(set(value)):
            raise ValueError("event reaction windows must not contain duplicates")
        return value


class PaperExecutionSettings(StrictSettingsModel):
    fill_slippage_pct: float = 0.0
    allow_partial_fills: bool = False


class ResearchAlertSettings(StrictSettingsModel):
    enabled: bool = False
    min_alert_severity: str = "ALERT"


class TelegramNotifierSettings(StrictSettingsModel):
    enabled: bool = True
    uri: str = "https://api.telegram.org/bot{token}/sendMessage"
    message_length_limit: int = 4096


class NotifierSettings(StrictSettingsModel):
    enabled: bool = True
    telegram: TelegramNotifierSettings = Field(default_factory=TelegramNotifierSettings)
    research_alerts: ResearchAlertSettings = Field(default_factory=ResearchAlertSettings)


class CandleIntervalSettings(StrictSettingsModel):
    """One canonical interval mapped to the Kite adapter's native interval."""

    kite_interval: str


class KiteInstrumentMappingSettings(StrictSettingsModel):
    """Kite-native instrument identifiers, isolated from the canonical universe."""

    index_instrument_symbols: dict[str, str] = Field(default_factory=lambda: {
        "NIFTY": "NIFTY 50", "BANKNIFTY": "NIFTY BANK",
        "FINNIFTY": "FINNIFTY", "MIDCPNIFTY": "MIDCPNIFTY",
    })
    equity_instrument_symbols: dict[str, str] = Field(default_factory=dict)
    spot_quote_keys: dict[str, str] = Field(default_factory=lambda: {
        "NIFTY": "NSE:NIFTY 50", "BANKNIFTY": "NSE:NIFTY BANK",
        "FINNIFTY": "FINNIFTY", "MIDCPNIFTY": "MIDCPNIFTY",
    })
    index_instrument_tokens: dict[str, int] = Field(default_factory=dict)

    @field_validator("index_instrument_symbols", "equity_instrument_symbols", "spot_quote_keys")
    @classmethod
    def validate_symbol_mappings(cls, values: dict[str, str]) -> dict[str, str]:
        if any(
            not key or key != key.strip() or key != key.upper() or not value or value != value.strip()
            for key, value in values.items()
        ):
            raise ValueError("market_data.kite.instruments mappings require canonical keys and non-empty values")
        return values


class ProviderAcquisitionSettings(StrictSettingsModel):
    """Vendor-neutral request admission policy; no provider-specific retry semantics."""

    max_in_flight_requests: int = Field(default=1, ge=1, le=16, strict=True)

    @field_validator("max_in_flight_requests", mode="before")
    @classmethod
    def parse_max_in_flight_requests(cls, value: object) -> object:
        if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
            return int(value)
        if type(value) is not int:
            raise ValueError("market_data.acquisition.max_in_flight_requests_must_be_an_integer")
        return value


class KiteAcquisitionSettings(StrictSettingsModel):
    """Kite adapter controls; provider-specific and never decision authority."""

    instruments: KiteInstrumentMappingSettings = Field(default_factory=KiteInstrumentMappingSettings)
    candle_intervals: dict[str, CandleIntervalSettings] = Field(default_factory=lambda: {
        "1m": CandleIntervalSettings(kite_interval="minute"),
        "day": CandleIntervalSettings(kite_interval="day"),
    })
    historical_request_min_interval_seconds: float = Field(default=0.34, ge=0.0, le=60.0, allow_inf_nan=False)
    historical_1m_chunk_days: int = Field(default=60, ge=1, le=60, strict=True)
    historical_day_chunk_days: int = Field(default=2000, ge=1, le=2000, strict=True)
    candle_poll_seconds: int = Field(default=60, ge=30, le=3600, strict=True)
    authentication_timeout_seconds: int = Field(default=10, ge=1, le=120, strict=True)
    websocket_connect_timeout_seconds: int = Field(default=30, ge=1, le=300, strict=True)
    websocket_reconnect_max_tries: int = Field(default=50, ge=0, le=1000, strict=True)
    websocket_reconnect_max_delay_seconds: int = Field(default=60, ge=1, le=300, strict=True)

    @field_validator("historical_request_min_interval_seconds", mode="before")
    @classmethod
    def parse_request_interval(cls, value: object) -> object:
        if isinstance(value, str):
            try:
                return float(value)
            except ValueError as exc:
                raise ValueError("kite historical request interval must be numeric") from exc
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("kite historical request interval must be numeric")
        return float(cast(str | int | float, value))

    @field_validator(
        "historical_1m_chunk_days",
        "historical_day_chunk_days",
        "candle_poll_seconds",
        "authentication_timeout_seconds",
        "websocket_connect_timeout_seconds",
        "websocket_reconnect_max_tries",
        "websocket_reconnect_max_delay_seconds",
        mode="before",
    )
    @classmethod
    def parse_integer_overrides(cls, value: object) -> object:
        if type(value) is str:
            if re.fullmatch(r"[0-9]+", value) is None:
                raise ValueError("kite acquisition integer settings must be canonical integer strings")
            value = int(value)
        if type(value) is not int:
            raise ValueError("kite acquisition integer settings must be integers")
        return value

    @model_validator(mode="after")
    def validate_canonical_candle_inputs(self) -> Self:
        required = {"1m", "day"}
        configured = set(self.candle_intervals)
        if configured != required:
            missing = sorted(required - configured)
            unsupported = sorted(configured - required)
            details = []
            if missing:
                details.append(f"missing canonical inputs: {', '.join(missing)}")
            if unsupported:
                details.append(f"provider intervals must not include derived intervals: {', '.join(unsupported)}")
            message = "market_data.kite.candle_intervals must contain exactly 1m and day"
            raise ValueError(f"{message} ({'; '.join(details)})")
        return self


class HistoricalAcquisitionSettings(StrictSettingsModel):
    """Bounded execution policy for explicit historical backfills."""

    enabled: bool = False
    workers: int = Field(default=2, ge=1, le=8, strict=True)
    max_in_flight_segments: int = Field(default=2, ge=1, le=16, strict=True)
    queue_capacity: int = Field(default=8, ge=1, le=64, strict=True)
    retries: int = Field(default=2, ge=0, le=10, strict=True)
    partition_days: int = Field(default=30, ge=1, le=2000, strict=True)
    max_candles_per_segment: int = Field(default=100_000, ge=1, le=500_000, strict=True)

    @model_validator(mode="after")
    def validate_bounds(self) -> Self:
        if self.max_in_flight_segments > self.queue_capacity:
            raise ValueError("historical max_in_flight_segments exceeds queue_capacity")
        if self.max_in_flight_segments > self.workers * 2:
            raise ValueError("historical in-flight segments exceed twice the worker count")
        return self


class ReferenceProviderAcquisitionSettings(StrictSettingsModel):
    """Provider-specific reference-feed transport and freshness controls."""

    rbi_http_timeout_seconds: int = Field(default=20, ge=1, le=120, strict=True)
    nse_http_timeout_seconds: int = Field(default=20, ge=1, le=120, strict=True)
    kite_forward_max_quote_age_seconds: int = Field(default=300, ge=1, le=3600, strict=True)

    @field_validator(
        "rbi_http_timeout_seconds",
        "nse_http_timeout_seconds",
        "kite_forward_max_quote_age_seconds",
        mode="before",
    )
    @classmethod
    def parse_integer_overrides(cls, value: object) -> object:
        if type(value) is str:
            if re.fullmatch(r"[0-9]+", value) is None:
                raise ValueError("reference acquisition settings must be canonical integer strings")
            value = int(value)
        if type(value) is not int:
            raise ValueError("reference acquisition settings must be integers")
        return value


class MarketDataSettings(StrictSettingsModel):
    """Canonical market universe and shared policy; provider-native IDs stay in adapters."""

    acquisition: ProviderAcquisitionSettings = Field(default_factory=ProviderAcquisitionSettings)
    historical: HistoricalAcquisitionSettings = Field(default_factory=HistoricalAcquisitionSettings)
    india_vix: IndiaVixInputSettings = Field(default_factory=IndiaVixInputSettings)
    kite: KiteAcquisitionSettings = Field(default_factory=KiteAcquisitionSettings)
    reference: ReferenceProviderAcquisitionSettings = Field(default_factory=ReferenceProviderAcquisitionSettings)
    default_symbol: str = "NIFTY"
    index_symbols: list[str] = Field(default_factory=lambda: ["NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"])
    equity: list[str] = Field(default_factory=list)

    @field_validator("index_symbols", "equity")
    @classmethod
    def validate_market_universe_symbols(cls, values: list[str]) -> list[str]:
        if (
            any(
                not value or value != value.strip() or value != value.upper()
                or any(character.isspace() for character in value)
                for value in values
            )
            or len(values) != len(set(values))
        ):
            raise ValueError("market_data universe symbols must be unique uppercase canonical symbols")
        return values

    @model_validator(mode="after")
    def validate_canonical_universe(self) -> Self:
        overlap = set(self.index_symbols) & set(self.equity)
        if overlap:
            raise ValueError(f"market_data index and equity universes must not overlap: {sorted(overlap)}")
        if self.default_symbol not in set(self.index_symbols) | set(self.equity):
            raise ValueError("market_data.default_symbol must belong to the configured index or equity universe")
        return self


class KiteSecrets(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="forbid",
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: Any,
        env_settings: Any,
        dotenv_settings: Any,
        file_secret_settings: Any,
    ) -> tuple[Any, ...]:
        """Keep shared dotenv keys outside this strict credential namespace."""

        def known_dotenv_settings() -> dict[str, Any]:
            values = dotenv_settings()
            allowed_fields = set(settings_cls.model_fields)
            return {key: value for key, value in values.items() if key in allowed_fields}

        return env_settings, known_dotenv_settings, init_settings, file_secret_settings

    kite_api_key: str = Field(default="", repr=False)
    kite_api_secret: str = Field(default="", repr=False)
    kite_user_id: str = Field(default="", repr=False)
    kite_password: str = Field(default="", repr=False)
    kite_totp_secret: str = Field(default="", repr=False)
    kite_auth_mode: str = "manual"
    kite_access_token: str = Field(default="", repr=False)
    kite_redirect_uri: str = ""
    telegram_bot_token: str = Field(default="", repr=False)
    telegram_chat_id: str = Field(default="", repr=False)


class SpecialSessionSettings(StrictSettingsModel):
    session_date: Date
    open_time: time
    close_time: time
    session_type: str


class TradingCalendarSettings(StrictSettingsModel):
    closed_dates: list[Date] = Field(default_factory=list)
    special_sessions: list[SpecialSessionSettings] = Field(default_factory=list)


class BacktestReadinessSettings(StrictSettingsModel):
    min_complete_days: int = 20
    min_iv_rv_aligned_days: int = 10
    min_regime_days: int = 10


class EventOutcomePanelSettings(StrictSettingsModel):
    adverse_return_threshold_pct: float = -1.0
    iv_crush_threshold: float = -0.02
    min_confidence: float = Field(default=0.0, ge=0.0, le=1.0)


REGIME_STRATEGY_CANDIDATE_TYPES = frozenset(
    {
        "iron_condor",
        "bull_put_credit_spread",
        "bear_put_debit_spread",
        "bear_call_credit_spread",
        "long_calendar_spread",
        "bull_call_debit_spread",
        "long_strangle",
        "call_calendar_spread",
        "long_gamma_event_straddle",
        "deferred_expiry_bear_call_credit_spread",
        "bear_call_debit_spread",
        "long_atm_straddle",
        "skew_adjusted_asymmetric_long_strangle",
        "skew_adjusted_long_straddle",
        "deferred_expiry_bull_call_debit_spread",
        "deferred_expiry_bear_put_debit_spread",
    }
)


class ResearchSettings(StrictSettingsModel):
    enforce_feature_availability: bool = True
    enforce_regime_policy: bool = True
    enforce_strategy_eligibility: bool = True
    min_history_observations: int = 1
    enable_parameter_experiments: bool = False
    # Research-only playbook candidates; never an execution allowlist.
    regime_strategy_candidates: dict[str, list[str]] = Field(default_factory=dict)
    backtest_readiness: BacktestReadinessSettings = Field(default_factory=BacktestReadinessSettings)
    event_outcomes: EventOutcomePanelSettings = EventOutcomePanelSettings()

    @model_validator(mode="after")
    def validate_regime_strategy_candidates(self) -> Self:
        candidates = self.regime_strategy_candidates
        if candidates:
            validate_regime_labels(candidates.keys(), context="research.regime_strategy_candidates")
            missing = sorted(set(REGIMES) - set(candidates))
            unexpected = sorted(set(candidates) - set(REGIMES))
            if missing or unexpected:
                raise ValueError(
                    "research.regime_strategy_candidates must cover all 108 canonical regimes; "
                    f"missing={missing}, unexpected={unexpected}"
                )
            invalid = sorted(
                key
                for key, values in candidates.items()
                if not isinstance(values, list)
                or not values
                or any(not isinstance(value, str) or not value.strip() for value in values)
                or len(values) != len(set(values))
            )
            if invalid:
                raise ValueError(
                    "research.regime_strategy_candidates values must be non-empty, unique candidate lists: "
                    f"{invalid}"
                )
            unsupported = sorted(
                {
                    candidate
                    for values in candidates.values()
                    for candidate in values
                    if candidate not in REGIME_STRATEGY_CANDIDATE_TYPES
                }
            )
            if unsupported:
                raise ValueError(
                    "research.regime_strategy_candidates contains unsupported playbook candidates: "
                    f"{unsupported}"
                )
            iron_condor_regimes = {
                label for label, values in candidates.items() if "iron_condor" in values
            }
            if iron_condor_regimes != set(IRON_CONDOR_REGIMES):
                raise ValueError(
                    "research.regime_strategy_candidates must map iron_condor to exactly the six "
                    "HIGH_VOL_CHOP playbook regimes"
                )
        return self


class WalkForwardSettings(StrictSettingsModel):
    train_days: int = 252
    test_days: int = 63
    step_days: int = 63
    min_train_trades: int = 10
    min_test_trades: int = 5

    @model_validator(mode="after")
    def validate_windows(self) -> WalkForwardSettings:
        if self.train_days <= 0:
            raise ValueError("train_days must be positive")
        if self.test_days <= 0:
            raise ValueError("test_days must be positive")
        if self.step_days <= 0:
            raise ValueError("step_days must be positive")
        if self.step_days > self.test_days:
            raise ValueError("step_days must not exceed test_days")

        return self


class MultiTimeframeEvidenceSettings(StrictSettingsModel):
    enabled: bool = True
    timeframes: list[str] = Field(
        default_factory=lambda: ["1m", "15m", "60m"],
        min_length=1,
    )
    history_limit: int = 6000


class TechnicalIndicatorSettings(StrictSettingsModel):
    enabled: bool = False
    timeframes: list[str] = Field(
        default_factory=lambda: ["1m", "15m", "60m"],
    )
    history_limit: int = 6000
    rsi_period: int = 14
    adx_period: int = 14
    ema_periods: list[int] = Field(
        default_factory=lambda: [9, 20, 50, 200],
    )


class VolumeFlowSettings(StrictSettingsModel):
    enabled: bool = False
    timeframes: list[str] = Field(
        default_factory=lambda: ["1m", "15m", "60m"],
    )
    history_limit: int = 6000
    baseline_periods: int = 30


class OptionPositioningSettings(StrictSettingsModel):
    enabled: bool = False
    pcr_high_threshold: float = 1.25
    pcr_low_threshold: float = 0.75
    iv_crush_decline_pct: float = 20.0
    history_limit: int = 100


class MarketStructureSettings(StrictSettingsModel):
    enabled: bool = False
    timeframes: list[str] = Field(
        default_factory=lambda: ["15m", "60m", "day"],
    )
    history_limit: int = 6000
    swing_lookback: int = 2
    opening_range_minutes: int = 15


class MarketContextSettings(StrictSettingsModel):
    enabled: bool = False

    symbols: list[str] = Field(
        default_factory=lambda: ["NIFTY", "BANKNIFTY"],
        min_length=1,
    )

    max_age_seconds: int = Field(
        default=86_400,
        gt=0,
    )

    @model_validator(mode="after")
    def validate_symbols(self) -> Self:
        if any(not symbol.strip() or symbol != symbol.strip() for symbol in self.symbols):
            raise ValueError(
                "market_context.symbols must contain non-empty symbolssymbols without surrounding whitespace"
            )

        if len(self.symbols) != len(set(self.symbols)):
            raise ValueError("market_context.symbols must not contain duplicates")

        return self


class ExecutionQualitySettings(StrictSettingsModel):
    enabled: bool = False
    max_quote_age_seconds: int = Field(default=300, gt=0)


class InstitutionalRegimeSettings(StrictSettingsModel):
    enabled: bool = False

    iv_history_limit: int = Field(default=250, ge=2)
    min_iv_history_observations: int = Field(default=30, ge=2)

    high_iv_rank_threshold: float = Field(
        default=70.0,
        ge=0.0,
        le=100.0,
        allow_inf_nan=False,
    )

    term_structure_tolerance: float = Field(
        default=0.002,
        ge=0.0,
        allow_inf_nan=False,
    )

    max_term_observation_age_seconds: int = Field(
        default=300,
        gt=0,
    )

    max_term_observation_gap_seconds: int = Field(
        default=30,
        ge=0,
    )

    price_action_daily_history_limit: int = Field(default=300, ge=267)
    price_action_minimum_daily_bars: int = Field(default=267, ge=267)
    price_action_confidence_floor: float = Field(default=0.0, ge=0.0, le=1.0)

    @model_validator(mode="after")
    def validate_price_action_history(self) -> Self:
        if self.price_action_daily_history_limit < self.price_action_minimum_daily_bars:
            raise ValueError("price_action_daily_history_limit must be >= price_action_minimum_daily_bars")
        return self

    @model_validator(mode="after")
    def validate_iv_history(self) -> Self:
        if self.iv_history_limit < self.min_iv_history_observations:
            raise ValueError("iv_history_limit must be >= min_iv_history_observations")

        return self


class EventImpactSettings(StrictSettingsModel):
    enabled: bool = False
    blackout_minutes_before: int = 30
    blackout_minutes_after: int = 30

    @model_validator(mode="after")
    def validate_blackout_windows(self) -> Self:
        if self.blackout_minutes_before < 0 or self.blackout_minutes_after < 0:
            raise ValueError("event_impact blackout minutes must be >= 0")
        return self


class EvidencePluginsSettings(StrictSettingsModel):
    multi_timeframe: MultiTimeframeEvidenceSettings = MultiTimeframeEvidenceSettings()
    event_risk: EventRiskSettings = EventRiskSettings()
    event_impact: EventImpactSettings = EventImpactSettings()
    event_reactions: EventReactionSettings = EventReactionSettings()
    technical_indicators: TechnicalIndicatorSettings = TechnicalIndicatorSettings()
    volume_flow: VolumeFlowSettings = VolumeFlowSettings()
    option_positioning: OptionPositioningSettings = OptionPositioningSettings()
    market_structure: MarketStructureSettings = MarketStructureSettings()
    market_context: MarketContextSettings = Field(default_factory=MarketContextSettings)
    execution_quality: ExecutionQualitySettings = Field(default_factory=ExecutionQualitySettings)
    institutional_regime: InstitutionalRegimeSettings = Field(default_factory=InstitutionalRegimeSettings)


class EvidenceSettings(StrictSettingsModel):
    enabled: bool = True
    plugins: EvidencePluginsSettings = EvidencePluginsSettings()


class DebugSettings(StrictSettingsModel):
    enable_option_stream_diagnostics: bool = False


def _load_yaml(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    value = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(value, dict):
        raise TypeError(f"{path} must contain a mapping")
    return value


class MedallionExecutionMode(StrEnum):
    PAPER = "paper"
    DRY_RUN = "dry_run"
    LIVE = "live"


class MedallionLayerSettings(StrictSettingsModel):
    enabled: bool = True
    root_path: Path = Path("data/medallion")


class MedallionIngestionSettings(StrictSettingsModel):
    """Bounded CPU/I/O preparation parallelism; DuckDB writes remain serialized."""

    segment_prepare_workers: int = Field(default=2, ge=1, le=8, strict=True)

    @field_validator("segment_prepare_workers", mode="before")
    @classmethod
    def parse_and_validate_worker_count(cls, value: object) -> object:
        # Pydantic Settings supplies environment overrides as strings. Parse
        # only canonical decimal strings, then enforce the exact runtime type
        # and range here so bools/floats cannot slip through coercion.
        if type(value) is str:
            if re.fullmatch(r"[0-9]+", value) is None:
                raise ValueError("medallion.ingestion.segment_prepare_workers must be an integer from 1 to 8")
            value = int(value)
        if type(value) is not int or not 1 <= value <= 8:
            raise ValueError("medallion.ingestion.segment_prepare_workers must be an integer from 1 to 8")
        return value


class MedallionReconciliationSettings(StrictSettingsModel):
    """Resource bounds for offline, read-only Medallion reconciliation jobs."""

    workers: int = Field(default=1, ge=1, le=8, strict=True)
    duckdb_threads: int = Field(default=4, ge=1, le=16, strict=True)
    duckdb_memory_limit: str = "2GB"
    progress_interval: int = Field(default=1_000, ge=1, le=100_000, strict=True)
    receipt_batch_size: int = Field(default=250, ge=1, le=5_000, strict=True)

    @field_validator("duckdb_memory_limit")
    @classmethod
    def validate_duckdb_memory_limit(cls, value: str) -> str:
        if re.fullmatch(r"[1-9][0-9]*(?:MB|GB)", value) is None:
            raise ValueError("medallion.reconciliation.duckdb_memory_limit must use a positive MB or GB value")
        amount = int(value[:-2])
        unit = value[-2:]
        megabytes = amount if unit == "MB" else amount * 1024
        if not 256 <= megabytes <= 16 * 1024:
            raise ValueError("medallion.reconciliation.duckdb_memory_limit must be between 256MB and 16GB")
        return value

    @model_validator(mode="after")
    def validate_worker_budgets(self) -> Self:
        if self.workers > self.duckdb_threads:
            raise ValueError("medallion.reconciliation.workers must not exceed duckdb_threads")
        amount = int(self.duckdb_memory_limit[:-2])
        megabytes = amount if self.duckdb_memory_limit.endswith("MB") else amount * 1024
        if megabytes // self.workers < 256:
            raise ValueError("medallion.reconciliation requires at least 256MB per worker")
        return self


class MedallionBronzeSettings(MedallionLayerSettings):
    # Per-event and aggregate batch limits are independent memory guardrails.
    max_payload_bytes: int = Field(default=4 * 1024 * 1024, ge=1, le=64 * 1024 * 1024, strict=True)
    max_batch_payload_bytes: int = Field(
        default=256 * 1024 * 1024,
        ge=4 * 1024 * 1024,
        le=2 * 1024 * 1024 * 1024,
        strict=True,
    )
    require_original_first_write: bool = True

    @field_validator("max_payload_bytes", "max_batch_payload_bytes", mode="before")
    @classmethod
    def parse_byte_limits(cls, value: object) -> object:
        if type(value) is str and re.fullmatch(r"[0-9]+", value):
            return int(value)
        return value

    @model_validator(mode="after")
    def validate_batch_capacity(self) -> Self:
        if self.max_batch_payload_bytes < self.max_payload_bytes:
            raise ValueError("medallion.bronze.max_batch_payload_bytes must be >= max_payload_bytes")
        return self


class MedallionSilverSettings(MedallionLayerSettings):
    max_revision_bytes: int = Field(default=8 * 1024 * 1024, ge=1, le=256 * 1024 * 1024, strict=True)
    require_source_link: bool = True

    @field_validator("max_revision_bytes", mode="before")
    @classmethod
    def parse_revision_byte_limit(cls, value: object) -> object:
        if type(value) is str and re.fullmatch(r"[0-9]+", value):
            return int(value)
        return value


class MedallionGoldSettings(MedallionLayerSettings):
    require_versioned_build: bool = True
    require_published_bundle: bool = True


class MedallionPublicationSettings(StrictSettingsModel):
    enabled: bool = True
    require_complete_evidence: bool = True


class MedallionAdmissionSettings(StrictSettingsModel):
    enabled: bool = True
    require_explicit_acceptance: bool = True
    reject_point_in_time_decision: bool = True


class MedallionGovernanceSettings(StrictSettingsModel):
    enabled: bool = True
    retention_days: int = Field(default=365, ge=1)
    require_final_audit: bool = True
    require_exact_replay: bool = True


class MedallionExecutionSettings(StrictSettingsModel):
    mode: MedallionExecutionMode = MedallionExecutionMode.PAPER
    live_enabled: bool = False
    require_explicit_user_authorization: bool = True
    kill_switch_enforced: bool = True


class MedallionExpansionSettings(StrictSettingsModel):
    enabled: bool = True
    underlyings: list[str] = Field(default_factory=lambda: ["NIFTY", "BANKNIFTY"])
    stock_options_enabled: bool = False
    stocks_enabled: bool = False
    spreads_enabled: bool = False
    multi_leg_strategies_enabled: bool = False


class MedallionWarmupPolicySettings(StrictSettingsModel):
    """Immutable, explicitly versioned requirements for one analytics family/timeframe."""

    policy_id: str
    policy_version: str
    analytics_family: str
    timeframe: str
    minimum_observations: int = Field(ge=1, strict=True)
    minimum_window_seconds: int = Field(ge=0, strict=True)
    maximum_age_seconds: int = Field(ge=1, strict=True)
    maximum_gap_seconds: int = Field(ge=0, strict=True)
    required_dependencies: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_family_scope(self) -> Self:
        if any(not value or value != value.strip() for value in (self.policy_id, self.policy_version)):
            raise ValueError("medallion.warmup policy identity must be non-empty and trimmed")
        if self.analytics_family == "realized_volatility":
            if self.timeframe != "1d" or self.minimum_observations < 274:
                raise ValueError("realized_volatility warmup requires timeframe=1d and minimum_observations>=274")
        elif self.analytics_family == "multi_timeframe_trend":
            required = {"1m": 60, "15m": 16, "60m": 61, "4h": 16}
            if self.timeframe not in required:
                raise ValueError("multi_timeframe_trend warmup timeframe must be one of 1m, 15m, 60m, or 4h")
            if self.minimum_observations < required[self.timeframe]:
                raise ValueError(
                    f"multi_timeframe_trend {self.timeframe} warmup requires "
                    f"minimum_observations>={required[self.timeframe]}"
                )
        else:
            raise ValueError("medallion.warmup analytics_family is unsupported")
        if any(not item or item != item.strip() for item in self.required_dependencies):
            raise ValueError("medallion.warmup required_dependencies must be non-empty and trimmed")
        if len(self.required_dependencies) != len(set(self.required_dependencies)):
            raise ValueError("medallion.warmup required_dependencies must not contain duplicates")
        return self


class MedallionWarmupSettings(StrictSettingsModel):
    """Versioned warmup policies applied to the dynamic admitted-instrument scope."""

    enabled: bool = False
    evaluation_interval_seconds: int = Field(default=60, ge=1, strict=True)
    max_instruments_per_cycle: int = Field(default=5, ge=1, le=1000, strict=True)
    # Legacy compatibility only: runtime scope is discovered from Medallion Silver.
    policies: list[MedallionWarmupPolicySettings] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_registry(self) -> Self:
        policy_ids = [item.policy_id for item in self.policies]
        policy_scopes = [(item.analytics_family, item.timeframe) for item in self.policies]
        if len(policy_ids) != len(set(policy_ids)):
            raise ValueError("medallion.warmup policy_id values must be unique")
        if len(policy_scopes) != len(set(policy_scopes)):
            raise ValueError("medallion.warmup family/timeframe policy scopes must be unique")
        if self.enabled and not self.policies:
            raise ValueError("enabled medallion.warmup requires a non-empty versioned policy registry")
        return self


class MedallionEvidencePolicySettings(StrictSettingsModel):
    """Versioned strategy policy assigning explicit roles to registered Gold evidence."""

    enabled: bool = True
    policy_id: str = "iron-condor-evidence-policy"
    policy_version: str = "1"
    family_roles: dict[str, str] = Field(
        default_factory=lambda: {
            "spot_features": "confirmation",
            "multi_timeframe": "confirmation",
            "har_rv": "observation",
            "vrp": "hard_gate",
            "institutional_regime": "hard_gate",
            "option_chain": "observation",
        }
    )

    @model_validator(mode="after")
    def validate_evidence_policy(self) -> Self:
        required = {
            "spot_features",
            "multi_timeframe",
            "har_rv",
            "vrp",
            "institutional_regime",
            "option_chain",
        }
        allowed = {
            "hard_gate",
            "soft_score",
            "confirmation",
            "contradiction",
            "observation",
            "veto",
            "risk_sizing",
        }
        if not self.policy_id.strip() or not self.policy_version.strip():
            raise ValueError("medallion.evidence_policy identity is required")
        if set(self.family_roles) != required or any(
            not isinstance(role, str) or role not in allowed for role in self.family_roles.values()
        ):
            raise ValueError("medallion.evidence_policy must assign one supported role to every registered family")
        return self


class MedallionDecisionContextFreshnessSettings(StrictSettingsModel):
    """Versioned, configurable freshness policy for atomic Gold decision contexts."""

    enabled: bool = True
    policy_id: str = "medallion-freshness-policy"
    policy_version: str = "1"
    mode: str = "observe"
    max_market_age_seconds: dict[str, int] = Field(
        default_factory=lambda: {
            "spot_features": 180,
            "multi_timeframe": 3900,
            "har_rv": 86400,
            "vrp": 300,
            "institutional_regime": 86400,
            "option_chain": 300,
        }
    )
    max_knowledge_age_seconds: dict[str, int] = Field(
        default_factory=lambda: {
            "spot_features": 180,
            "multi_timeframe": 3900,
            "har_rv": 86400,
            "vrp": 300,
            "institutional_regime": 86400,
            "option_chain": 300,
        }
    )
    max_publication_lag_seconds: dict[str, int] = Field(
        default_factory=lambda: {
            "spot_features": 60,
            "multi_timeframe": 60,
            "har_rv": 300,
            "vrp": 60,
            "institutional_regime": 300,
            "option_chain": 60,
        }
    )
    max_age_by_timeframe_seconds: dict[str, int] = Field(
        default_factory=lambda: {"1m": 180, "15m": 1200, "60m": 3900, "4h": 259200}
    )
    max_age_sessions: dict[str, int] = Field(default_factory=lambda: {"har_rv": 1, "institutional_regime": 1})
    max_knowledge_age_sessions: dict[str, int] = Field(default_factory=lambda: {"har_rv": 1, "institutional_regime": 1})

    @field_validator(
        "max_market_age_seconds",
        "max_knowledge_age_seconds",
        "max_publication_lag_seconds",
        "max_age_by_timeframe_seconds",
        "max_age_sessions",
        "max_knowledge_age_sessions",
    )
    @classmethod
    def validate_positive_freshness_limits(cls, values: dict[str, int]) -> dict[str, int]:
        if not values or any(type(value) is not int or value <= 0 for value in values.values()):
            raise ValueError("medallion decision-context freshness limits must be positive integers")
        if any(not key or key != key.strip() for key in values):
            raise ValueError("medallion decision-context freshness keys must be non-empty and trimmed")
        return values

    @model_validator(mode="after")
    def validate_policy(self) -> Self:
        families = {
            "spot_features",
            "multi_timeframe",
            "har_rv",
            "vrp",
            "institutional_regime",
            "option_chain",
        }
        if any(
            not isinstance(value, str) or not value or value != value.strip()
            for value in (self.policy_id, self.policy_version)
        ):
            raise ValueError("medallion decision-context freshness policy identity is required")
        if self.mode not in {"observe", "enforce"}:
            raise ValueError("medallion decision-context freshness mode must be observe or enforce")
        for field_name in (
            "max_market_age_seconds",
            "max_knowledge_age_seconds",
            "max_publication_lag_seconds",
        ):
            if set(getattr(self, field_name)) != families:
                raise ValueError(f"medallion decision-context freshness {field_name} must define all six families")
        if set(self.max_age_sessions) - families or set(self.max_knowledge_age_sessions) - families:
            raise ValueError("medallion decision-context session limits contain an unsupported family")
        return self


class MedallionDecisionContextRelayRetentionSettings(StrictSettingsModel):
    """Opt-in hot-spool retention and verified archive compaction policy."""

    enabled: bool = False
    hot_retention_days: int = Field(default=30, ge=1, le=36_500, strict=True)
    max_events_per_cycle: int = Field(default=100, ge=1, le=1_000, strict=True)
    interval_seconds: int = Field(default=3_600, ge=60, le=86_400, strict=True)


class NativeSurfaceReferenceSettings(StrictSettingsModel):
    """Opt-in owner acquisition for NSE calendar, Kite forwards and RBI IV30 inputs."""

    enabled: bool = False
    underlyings: list[str] = Field(default_factory=lambda: ["NIFTY"])
    max_forward_quote_age_seconds: int = Field(default=300, ge=1, le=300, strict=True)

    @field_validator("underlyings")
    @classmethod
    def validate_underlyings(cls, values: list[str]) -> list[str]:
        if (
            not values
            or any(
                not value
                or value != value.strip()
                or value != value.upper()
                or any(character.isspace() for character in value)
                for value in values
            )
            or len(values) != len(set(values))
        ):
            raise ValueError("medallion.native_surface underlyings must be unique uppercase symbols")
        return values

def _memory_limit_bytes(value: str) -> int:
    match = re.fullmatch(r"([1-9][0-9]*)(MB|GB)", value)
    if match is None:
        raise ValueError("Medallion memory limits must use a positive integer MB or GB value")
    amount = int(match.group(1))
    return amount * (1024**2 if match.group(2) == "MB" else 1024**3)


class MedallionHistoricalResourceSettings(StrictSettingsModel):
    """Aggregate historical DuckDB budget, split across source and target connections."""

    memory_limit: str = "12GB"
    source_memory_limit: str = "2GB"

    @field_validator("memory_limit", "source_memory_limit")
    @classmethod
    def validate_memory_limits(cls, value: str) -> str:
        _memory_limit_bytes(value)
        return value

    @model_validator(mode="after")
    def validate_connection_split(self) -> Self:
        if _memory_limit_bytes(self.source_memory_limit) >= _memory_limit_bytes(self.memory_limit):
            raise ValueError("Historical source memory must be smaller than the aggregate historical budget")
        return self

    @property
    def target_memory_limit(self) -> str:
        target_bytes = _memory_limit_bytes(self.memory_limit) - _memory_limit_bytes(self.source_memory_limit)
        if target_bytes % (1024**3) == 0:
            return f"{target_bytes // (1024**3)}GB"
        return f"{target_bytes // (1024**2)}MB"


class MedallionLiveResourceSettings(StrictSettingsModel):
    """Aggregate live DuckDB budget split across the market-data and Medallion stores."""

    memory_limit: str = "4GB"
    market_data_memory_limit: str = "2GB"
    medallion_memory_limit: str = "2GB"

    @field_validator("memory_limit", "market_data_memory_limit", "medallion_memory_limit")
    @classmethod
    def validate_memory_limits(cls, value: str) -> str:
        _memory_limit_bytes(value)
        return value

    @model_validator(mode="after")
    def validate_connection_split(self) -> Self:
        allocated = _memory_limit_bytes(self.market_data_memory_limit) + _memory_limit_bytes(
            self.medallion_memory_limit
        )
        if allocated > _memory_limit_bytes(self.memory_limit):
            raise ValueError("Live market-data plus Medallion allocations exceed the aggregate live budget")
        return self


class MedallionResourceSettings(StrictSettingsModel):
    """Machine-level DuckDB budget shared by historical and live workloads."""

    machine_budget_limit: str = "16GB"
    historical: MedallionHistoricalResourceSettings = Field(
        default_factory=MedallionHistoricalResourceSettings
    )
    live: MedallionLiveResourceSettings = Field(default_factory=MedallionLiveResourceSettings)

    @field_validator("machine_budget_limit")
    @classmethod
    def validate_machine_budget(cls, value: str) -> str:
        _memory_limit_bytes(value)
        return value

    @model_validator(mode="after")
    def validate_aggregate_budget(self) -> Self:
        allocated = (
            _memory_limit_bytes(self.historical.memory_limit)
            + _memory_limit_bytes(self.live.memory_limit)
        )
        if allocated > _memory_limit_bytes(self.machine_budget_limit):
            raise ValueError("Historical plus live DuckDB budgets exceed medallion.resources.machine_budget_limit")
        return self


class MedallionSettings(StrictSettingsModel):
    enabled: bool = True
    root_path: Path = Path("data/medallion")
    resources: MedallionResourceSettings = Field(default_factory=MedallionResourceSettings)
    ingestion: MedallionIngestionSettings = Field(default_factory=MedallionIngestionSettings)
    reconciliation: MedallionReconciliationSettings = Field(default_factory=MedallionReconciliationSettings)
    bronze: MedallionBronzeSettings = Field(default_factory=MedallionBronzeSettings)
    silver: MedallionSilverSettings = Field(default_factory=MedallionSilverSettings)
    gold: MedallionGoldSettings = Field(default_factory=MedallionGoldSettings)
    publication: MedallionPublicationSettings = Field(default_factory=MedallionPublicationSettings)
    admission: MedallionAdmissionSettings = Field(default_factory=MedallionAdmissionSettings)
    governance: MedallionGovernanceSettings = Field(default_factory=MedallionGovernanceSettings)
    execution: MedallionExecutionSettings = Field(default_factory=MedallionExecutionSettings)
    expansion: MedallionExpansionSettings = Field(default_factory=MedallionExpansionSettings)
    warmup: MedallionWarmupSettings = Field(default_factory=MedallionWarmupSettings)
    evidence_policy: MedallionEvidencePolicySettings = Field(default_factory=MedallionEvidencePolicySettings)
    decision_context_freshness: MedallionDecisionContextFreshnessSettings = Field(
        default_factory=MedallionDecisionContextFreshnessSettings
    )
    decision_context_relay_retention: MedallionDecisionContextRelayRetentionSettings = Field(
        default_factory=MedallionDecisionContextRelayRetentionSettings
    )
    native_surface: NativeSurfaceReferenceSettings = Field(default_factory=NativeSurfaceReferenceSettings)

    @model_validator(mode="after")
    def validate_medallion_safety(self) -> MedallionSettings:
        if self.warmup.enabled and (not self.enabled or not self.bronze.enabled or not self.silver.enabled):
            raise ValueError("Medallion warmup requires Medallion, Bronze, and Silver to be enabled")
        if self.native_surface.enabled and (not self.enabled or not self.bronze.enabled or not self.silver.enabled):
            raise ValueError("Native surface references require Medallion, Bronze, and Silver to be enabled")
        # Live order execution is outside the approved project scope. Keep both
        # the mode and its enablement flag fail-closed; explicit authorization
        # is not sufficient to override this milestone-level prohibition.
        if self.execution.mode == MedallionExecutionMode.LIVE or self.execution.live_enabled:
            raise ValueError("Live Medallion execution is prohibited; use paper or dry_run mode")
        if self.admission.reject_point_in_time_decision is not True:
            raise ValueError("Medallion admission must reject POINT_IN_TIME_DECISION")
        if self.governance.require_exact_replay is not True:
            raise ValueError("Medallion governance must require exact replay")
        return self


class Settings(BaseSettings):
    """Inherits from BaseSettings to correctly process environmental variables and YAML loading."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="forbid",
        env_nested_delimiter="__",  # Allows setting secrets via SECRETS__KITE_API_KEY
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: Any,
        env_settings: Any,
        dotenv_settings: Any,
        file_secret_settings: Any,
    ) -> tuple[Any, ...]:
        """Apply deployment overrides while isolating legacy flat dotenv keys.

        The root Settings model is strict for YAML/init data. A shared .env may
        also contain flat credentials consumed by the dedicated KiteSecrets
        model (or unrelated integrations); those keys must not be injected as
        unknown root Settings fields. Nested root overrides such as
        MEDALLION__INGESTION__SEGMENT_PREPARE_WORKERS remain available.
        """

        def known_dotenv_settings() -> dict[str, Any]:
            values = dotenv_settings()
            allowed_fields = set(settings_cls.model_fields)
            return {key: value for key, value in values.items() if key in allowed_fields}

        return env_settings, known_dotenv_settings, init_settings, file_secret_settings

    india_vix_history_csv: Path | None = Field(
        default=None,
        validation_alias=AliasChoices("india_vix_history_csv", "NSE_INDIA_VIX_HISTORY_CSV"),
    )
    safety: SafetySettings = Field(default_factory=SafetySettings)
    universe: UniverseSettings = Field(default_factory=UniverseSettings)
    runtime: RuntimeSettings = Field(default_factory=RuntimeSettings)
    storage: StorageSettings = Field(default_factory=StorageSettings)
    analytics: AnalyticsSettings = Field(default_factory=AnalyticsSettings)
    risk: RiskSettings = Field(default_factory=RiskSettings)
    exits: ExitSettings = Field(default_factory=ExitSettings)
    paper_execution: PaperExecutionSettings = Field(default_factory=PaperExecutionSettings)
    market_data: MarketDataSettings = Field(default_factory=MarketDataSettings)
    notifier: NotifierSettings = Field(default_factory=NotifierSettings)
    redis_url: str | None = Field(default=None, repr=False)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    decision_event_transport: DecisionEventTransportSettings = Field(default_factory=DecisionEventTransportSettings)
    quack: QuackSettings = Field(default_factory=QuackSettings)
    native_surface_quack: NativeSurfaceQuackSettings = Field(default_factory=NativeSurfaceQuackSettings)
    native_iv30: NativeIV30Settings = Field(default_factory=NativeIV30Settings)
    secrets: KiteSecrets = Field(default_factory=KiteSecrets)
    trading_calendar: TradingCalendarSettings = Field(default_factory=TradingCalendarSettings)
    research: ResearchSettings = Field(default_factory=ResearchSettings)
    strategies: dict[str, IronCondorProfileSettings] = Field(default_factory=dict)
    walk_forward: WalkForwardSettings = Field(default_factory=WalkForwardSettings)
    evidence: EvidenceSettings = Field(default_factory=EvidenceSettings)
    debug: DebugSettings = Field(default_factory=DebugSettings)
    medallion: MedallionSettings = Field(default_factory=MedallionSettings)

    @model_validator(mode="after")
    def validate_safety(self) -> Self:
        """Validate safety and numeric constraints after Pydantic has parsed all sources."""
        if self.safety.trading_enabled and (self.safety.dry_run or self.safety.paper_trading):
            raise ValueError("Live mode requires DRY_RUN=false and PAPER_TRADING=false")
        if self.safety.trading_enabled:
            raise ValueError("Live trading is blocked in this milestone")

        if self.runtime.stale_seconds <= 0 or self.runtime.loop_interval_seconds <= 0:
            raise ValueError("Runtime timing must be positive")

        if not 0 <= self.analytics.min_iv_rank <= 100:
            raise ValueError("min_iv_rank must be 0-100")

        if self.risk.max_lots_per_order < 1:
            raise ValueError("max_lots_per_order must be >=1")

        return self

    def get_strategy_profile(
        self,
        strategy_id: str,
    ) -> StrategyProfileSettings:
        profile = self.strategies.get(strategy_id)

        if profile is None:
            raise ValueError(f"No strategy profile configured: {strategy_id!r}")

        return profile

    @model_validator(mode="after")
    def validate_strategy_profiles(self) -> Self:
        for strategy_id, profile in self.strategies.items():
            expected_type = STRATEGY_PROFILE_TYPES.get(profile.strategy_type)

            if expected_type is None or not isinstance(profile, expected_type):
                raise ValueError(f"Strategy {strategy_id!r} has invalid strategy_type {profile.strategy_type!r}")

            if strategy_id in self.safety.allowed_strategies and not profile.enabled:
                raise ValueError(
                    f"Strategy {strategy_id!r} is enabled in safety.allowed_strategies but its profile is disabled"
                )

            overlap = set(profile.regime_policy.allowed_regimes) & set(profile.regime_policy.blocked_regimes)

            if overlap:
                raise ValueError(
                    f"Strategy {strategy_id!r} has overlapping allowed and blocked regimes: {sorted(overlap)}"
                )

            # Charter: regime policies use only exact canonical four-component
            # labels; iron condors may only allow the six playbook IC regimes.
            validate_regime_labels(
                profile.regime_policy.allowed_regimes,
                context=f"strategies.{strategy_id}.regime_policy.allowed_regimes",
            )
            validate_regime_labels(
                profile.regime_policy.blocked_regimes,
                context=f"strategies.{strategy_id}.regime_policy.blocked_regimes",
            )
            if isinstance(profile, IronCondorProfileSettings):
                outside = sorted(set(profile.regime_policy.allowed_regimes) - IRON_CONDOR_REGIMES)
                if outside:
                    raise ValueError(
                        f"Strategy {strategy_id!r} allows non-iron-condor regimes {outside}; "
                        "iron-condor allowlist must be a subset of the six playbook "
                        "HIGH_VOL_CHOP regimes (H06, H12, H18, H24, H30, H36)"
                    )

        return self

    @model_validator(mode="before")
    @classmethod
    def normalize_strategy_profiles(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data

        strategies = data.get("strategies")
        if not isinstance(strategies, dict):
            return data

        normalized: dict[str, Any] = {}
        for strategy_id, profile in strategies.items():
            if isinstance(profile, StrategyProfileSettings):
                normalized[strategy_id] = profile
                continue

            if not isinstance(profile, dict):
                raise TypeError(f"strategies.{strategy_id} must be a mapping")

            strategy_type = profile.get("strategy_type")
            if not isinstance(strategy_type, str):
                raise TypeError(f"Unknown strategy_type {strategy_type!r} for strategy {strategy_id!r}")

            profile_type = STRATEGY_PROFILE_TYPES.get(strategy_type)

            if profile_type is None:
                raise ValueError(f"Unknown strategy_type {strategy_type!r} for strategy {strategy_id!r}")

            normalized[strategy_id] = profile_type(**profile)

        data["strategies"] = normalized
        return data

    def get_effective_risk_settings(
        self,
        strategy_id: str,
    ) -> RiskSettings:
        profile = self.get_strategy_profile(strategy_id)
        effective = self.risk.model_copy(deep=True)

        profile_risk = profile.risk.model_dump(exclude_unset=True)

        for key, value in profile_risk.items():
            if hasattr(effective, key):
                setattr(effective, key, value)

        return effective

    def get_effective_exit_settings(
        self,
        strategy_id: str,
    ) -> ExitSettings:
        profile = self.get_strategy_profile(strategy_id)
        effective = self.exits.model_copy(deep=True)

        profile_exits = profile.exits.model_dump(exclude_unset=True)

        for key, value in profile_exits.items():
            if hasattr(effective, key):
                setattr(effective, key, value)

        return effective

    def get_effective_min_iv_rank(
        self,
        strategy_id: str,
    ) -> float:
        profile = self.get_strategy_profile(strategy_id)

        if profile.min_iv_rank is not None:
            return profile.min_iv_rank

        return self.analytics.min_iv_rank


def _apply_trading_data_root(settings: Settings) -> Settings:
    """Rebase every configured storage/Medallion root beneath TRADING_DATA_ROOT.

    The environment variable is deliberately a process-level deployment
    override. Without it, existing YAML paths remain unchanged for backwards
    compatibility.
    """
    configured_root = os.environ.get("TRADING_DATA_ROOT")
    if not configured_root:
        return settings

    root = Path(configured_root).expanduser()
    medallion_root = root / "medallion"
    storage = settings.storage.model_copy(
        update={
            # db_path is a legacy monolithic-store setting. Do not silently
            # rebase it to a new monolithic database: operational processes
            # must migrate to the three charter-owned store factories.
            "parquet_dir": root / "parquet",
        }
    )
    medallion = settings.medallion.model_copy(
        update={
            "root_path": medallion_root,
            "bronze": settings.medallion.bronze.model_copy(update={"root_path": medallion_root / "bronze"}),
            "silver": settings.medallion.silver.model_copy(update={"root_path": medallion_root / "silver"}),
            "gold": settings.medallion.gold.model_copy(update={"root_path": medallion_root / "gold"}),
        }
    )
    return settings.model_copy(update={"storage": storage, "medallion": medallion})


def load_settings(path: str | Path | None = None) -> Settings:
    """Load YAML settings, with explicit path > NSE_QUANT_SETTINGS > default path.

    Environment variables and .env values override YAML values through the
    Settings source ordering; secrets remain environment-only.
    """
    configured_path = path if path is not None else os.environ.get("NSE_QUANT_SETTINGS")
    settings_path = Path(configured_path) if configured_path is not None else SETTINGS_YAML
    yaml_data = _load_yaml(settings_path)
    return _apply_trading_data_root(Settings(**yaml_data))


def get_settings(path: str | Path | None = None) -> Settings:
    """Return validated settings. Kept as a function for testability."""
    return load_settings(path) if path is not None else settings


settings = load_settings()
