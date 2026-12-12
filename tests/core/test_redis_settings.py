"""Tests for governed Redis telemetry configuration."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from nse_quant.core.settings import RedisSettings, Settings


def test_redis_settings_preserve_url_opt_in_defaults() -> None:
    settings = RedisSettings()

    assert settings.enabled is True
    assert settings.heartbeat_ttl_seconds == 90
    assert settings.heartbeat_ttl_multiplier == 3
    assert settings.connect_timeout_seconds == 1.0
    assert settings.socket_timeout_seconds == 1.0
    assert settings.health_check_interval_seconds == 15
    assert settings.retry_initial_seconds == 1.0
    assert settings.retry_max_seconds == 30.0
    assert settings.worker_join_timeout_seconds == 3.0
    assert settings.health_max_age_seconds == 45.0
    assert settings.health_scan_count == 100
    assert settings.health_max_records == 1000


def test_redis_retry_maximum_must_not_be_below_initial_delay() -> None:
    with pytest.raises(ValidationError, match="retry_max_seconds_must_be_at_least"):
        RedisSettings(retry_initial_seconds=5.0, retry_max_seconds=2.0)


def test_redis_nested_environment_overrides_are_typed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS__ENABLED", "true")
    monkeypatch.setenv("REDIS__HEALTH_MAX_AGE_SECONDS", "60")
    monkeypatch.setenv("REDIS__HEALTH_SCAN_COUNT", "250")
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6379/0")

    settings = Settings(_env_file=None)

    assert settings.redis.enabled is True
    assert settings.redis.health_max_age_seconds == 60.0
    assert settings.redis.health_scan_count == 250
    assert settings.redis_url == "redis://127.0.0.1:6379/0"


def test_redis_can_be_disabled_with_nested_environment_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS__ENABLED", "false")
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6379/0")

    settings = Settings(_env_file=None)

    assert settings.redis.enabled is False
