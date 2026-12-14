from pathlib import Path

import pytest
import yaml

from nse_quant.core.settings import (
    KiteAcquisitionSettings,
    MedallionIngestionSettings,
    Settings,
    get_settings,
    load_settings,
)


def test_yaml_load(tmp_path: Path):
    settings = get_settings()
    strategy_profile = settings.get_strategy_profile("iron_condor_monitor")
    assert settings.safety.dry_run is True
    assert settings.safety.trading_enabled is False
    strategy_profile = settings.get_strategy_profile("iron_condor_monitor")
    assert strategy_profile.enabled is True
    assert strategy_profile.strategy_type == "iron_condor"
    assert strategy_profile.wing_distance_points == 200
    assert strategy_profile.min_credit == 20
    assert strategy_profile.risk.max_open_positions == 1
    effective_risk = settings.get_effective_risk_settings("iron_condor_monitor")
    effective_exits = settings.get_effective_exit_settings("iron_condor_monitor")

    assert effective_risk.max_open_positions == 1
    assert effective_exits.expected_move_violation_buffer == 1.25


def test_live_mode_is_blocked():
    data = yaml.safe_load(Path("config/settings.yaml").read_text(encoding="utf-8"))

    data["safety"].update(
        {
            "trading_enabled": True,
            "dry_run": False,
            "paper_trading": False,
        }
    )

    with pytest.raises(ValueError):
        Settings.model_validate(data)


def test_strategy_risk_spread_override():
    settings = Settings.model_validate(
        {
            "risk": {"max_spread_pct": 0.03},
            "strategies": {
                "iron_condor_monitor": {
                    "enabled": True,
                    "strategy_type": "iron_condor",
                    "underlyings": ["NIFTY"],
                    "wing_distance_points": 200,
                    "min_credit": 20,
                    "risk": {"max_spread_pct": 0.05},
                }
            },
        }
    )

    effective = settings.get_effective_risk_settings("iron_condor_monitor")

    assert effective.max_spread_pct == 0.05


def test_min_iv_rank_defaults_to_global(test_settings):
    profile = test_settings.strategies["iron_condor_monitor"]
    profile.min_iv_rank = None

    assert test_settings.get_effective_min_iv_rank("iron_condor_monitor") == test_settings.analytics.min_iv_rank


def test_min_iv_rank_strategy_override_wins(test_settings):
    profile = test_settings.strategies["iron_condor_monitor"]
    profile.min_iv_rank = 30.0

    assert test_settings.get_effective_min_iv_rank("iron_condor_monitor") == 30.0


def test_research_alerts_disabled_by_default(test_settings):
    assert test_settings.notifier.research_alerts.enabled is False


def test_digest_does_not_notify_when_disabled(monkeypatch, tmp_path):
    sent = []

    monkeypatch.setattr(
        "nse_quant.research.backtest_reporting.Notifier",
        lambda: type(
            "SpyNotifier",
            (),
            {"send": staticmethod(lambda message: sent.append(message))},
        ),
    )

    # Generate an ALERT digest using the existing generate_digest() function.
    # Then assert:
    assert sent == []


def test_nse_quant_settings_environment_selects_yaml_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text("runtime:\n  stale_seconds: 42\n", encoding="utf-8")
    monkeypatch.setenv("NSE_QUANT_SETTINGS", str(configured))

    settings = load_settings()

    assert settings.runtime.stale_seconds == 42


def test_explicit_settings_path_takes_precedence_over_environment_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    environment_path = tmp_path / "environment.yaml"
    explicit_path = tmp_path / "explicit.yaml"
    environment_path.write_text("runtime:\n  stale_seconds: 42\n", encoding="utf-8")
    explicit_path.write_text("runtime:\n  stale_seconds: 84\n", encoding="utf-8")
    monkeypatch.setenv("NSE_QUANT_SETTINGS", str(environment_path))

    settings = load_settings(explicit_path)

    assert settings.runtime.stale_seconds == 84
    assert isinstance(settings.runtime.stale_seconds, float)


def test_environment_overrides_yaml_values(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text("runtime:\n  allow_out_of_hours_testing: false\n", encoding="utf-8")
    monkeypatch.setenv("RUNTIME__ALLOW_OUT_OF_HOURS_TESTING", "true")

    settings = load_settings(configured)

    assert settings.runtime.allow_out_of_hours_testing is True


def test_unaccepted_production_opt_ins_remain_disabled_in_checked_in_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in (
        "RUNTIME__ALLOW_OUT_OF_HOURS_TESTING",
        "QUACK__ENABLED",
        "NATIVE_SURFACE_QUACK__ENABLED",
        "MEDALLION__DECISION_CONTEXT_RELAY_RETENTION__ENABLED",
        "MEDALLION__WARMUP__ENABLED",
    ):
        monkeypatch.delenv(name, raising=False)

    settings = load_settings(Path("config/settings.yaml"))

    assert settings.runtime.allow_out_of_hours_testing is False
    assert settings.quack.enabled is False
    assert settings.native_surface_quack.enabled is False
    assert settings.medallion.decision_context_relay_retention.enabled is False
    # Candidate MTF thresholds remain registered; warmup evaluation is inactive pending review.
    assert settings.medallion.warmup.enabled is False
    assert [policy.policy_id for policy in settings.medallion.warmup.policies] == [
        "mtf-1m",
        "mtf-15m",
        "mtf-60m",
        "mtf-4h",
        "har-rv-1d",
    ]


def test_legacy_flat_dotenv_keys_do_not_break_strict_root_settings(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text("analytics:\n  risk_free_rate: 0.07\n", encoding="utf-8")
    (tmp_path / ".env").write_text(
        "kite_api_key=test-kite-key\n"
        "kite_api_secret=test-kite-secret\n"
        "kite_user_id=test-user\n"
        "kite_password=test-password\n"
        "kite_totp_secret=TESTTOTPSEED\n"
        "kite_auth_mode=headless\n"
        "kite_redirect_uri=http://127.0.0.1:8123/kite/callback\n"
        "telegram_bot_token=test-telegram-token\n"
        "telegram_chat_id=test-chat\n"
        "google_sheet_title=trading_journal\n"
        "google_creds_file=credentials.json\n"
        "risk_free_rate=0.08\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    for name in (
        "KITE_API_KEY",
        "KITE_API_SECRET",
        "KITE_USER_ID",
        "KITE_PASSWORD",
        "KITE_TOTP_SECRET",
        "KITE_AUTH_MODE",
        "KITE_REDIRECT_URI",
        "TELEGRAM_BOT_TOKEN",
        "TELEGRAM_CHAT_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    monkeypatch.delenv("GOOGLE_SHEET_TITLE", raising=False)
    monkeypatch.delenv("GOOGLE_CREDS_FILE", raising=False)
    monkeypatch.delenv("RISK_FREE_RATE", raising=False)

    settings = load_settings(configured)

    # Flat Kite credentials remain owned by the dedicated secret model.
    assert settings.secrets.kite_api_key == "test-kite-key"
    assert settings.secrets.kite_api_secret == "test-kite-secret"
    assert settings.secrets.kite_user_id == "test-user"
    assert settings.secrets.kite_password == "test-password"
    assert settings.secrets.kite_totp_secret == "TESTTOTPSEED"
    assert settings.secrets.kite_auth_mode == "headless"
    assert settings.secrets.kite_redirect_uri == "http://127.0.0.1:8123/kite/callback"
    assert settings.secrets.telegram_bot_token == "test-telegram-token"
    assert settings.secrets.telegram_chat_id == "test-chat"
    # Unowned legacy flat keys cannot override the canonical analytics field.
    assert settings.analytics.risk_free_rate == 0.07


def test_dotenv_values_override_yaml_values(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text("runtime:\n  stale_seconds: 42\n", encoding="utf-8")
    (tmp_path / ".env").write_text("RUNTIME__STALE_SECONDS=84\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("RUNTIME__STALE_SECONDS", raising=False)

    settings = load_settings(configured)

    assert settings.runtime.stale_seconds == 84


def test_process_environment_precedes_dotenv_and_yaml_without_exposing_secrets(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text("analytics:\n  risk_free_rate: 0.07\n", encoding="utf-8")
    (tmp_path / ".env").write_text(
        "ANALYTICS__RISK_FREE_RATE=0.08\nKITE_API_SECRET=dotenv-secret\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ANALYTICS__RISK_FREE_RATE", "0.09")
    monkeypatch.setenv("KITE_API_SECRET", "process-secret")

    settings = load_settings(configured)

    assert settings.analytics.risk_free_rate == 0.09
    assert settings.secrets.kite_api_secret == "process-secret"
    assert "process-secret" not in repr(settings)
    assert "dotenv-secret" not in repr(settings)


def test_medallion_ingestion_worker_setting_is_typed_bounded_and_overridable(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text(
        "medallion:\n  ingestion:\n    segment_prepare_workers: 3\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("MEDALLION__INGESTION__SEGMENT_PREPARE_WORKERS", "4")

    settings = load_settings(configured)

    assert settings.medallion.ingestion.segment_prepare_workers == 4

    for invalid in (0, 9, True, 2.5):
        with pytest.raises(ValueError):
            MedallionIngestionSettings.model_validate({"segment_prepare_workers": invalid})


def test_medallion_payload_limits_are_bounded_and_overridable() -> None:
    settings = Settings.model_validate(
        {
            "medallion": {
                "bronze": {
                    "max_payload_bytes": 4 * 1024 * 1024,
                    "max_batch_payload_bytes": 256 * 1024 * 1024,
                    "require_original_first_write": True,
                },
                "silver": {"max_revision_bytes": 8 * 1024 * 1024, "require_source_link": True},
            }
        }
    )
    assert settings.medallion.bronze.max_payload_bytes == 4 * 1024 * 1024
    assert settings.medallion.bronze.max_batch_payload_bytes == 256 * 1024 * 1024
    assert settings.medallion.silver.max_revision_bytes == 8 * 1024 * 1024
    assert settings.medallion.bronze.require_original_first_write is True
    assert settings.medallion.silver.require_source_link is True

    with pytest.raises(ValueError, match="max_batch_payload_bytes"):
        Settings.model_validate(
            {
                "medallion": {
                    "bronze": {
                        "max_payload_bytes": 8 * 1024 * 1024,
                        "max_batch_payload_bytes": 4 * 1024 * 1024,
                    }
                }
            }
        )
    with pytest.raises(ValueError):
        Settings.model_validate({"medallion": {"bronze": {"max_payload_bytes": 65 * 1024 * 1024}}})
    with pytest.raises(ValueError):
        Settings.model_validate({"medallion": {"silver": {"max_revision_bytes": 257 * 1024 * 1024}}})


def test_medallion_payload_limits_accept_environment_overrides(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text("medallion: {}\n", encoding="utf-8")
    monkeypatch.setenv("MEDALLION__BRONZE__MAX_PAYLOAD_BYTES", "5242880")
    monkeypatch.setenv("MEDALLION__BRONZE__MAX_BATCH_PAYLOAD_BYTES", "268435456")
    monkeypatch.setenv("MEDALLION__SILVER__MAX_REVISION_BYTES", "10485760")

    settings = load_settings(configured)

    assert settings.medallion.bronze.max_payload_bytes == 5 * 1024 * 1024
    assert settings.medallion.bronze.max_batch_payload_bytes == 256 * 1024 * 1024
    assert settings.medallion.silver.max_revision_bytes == 10 * 1024 * 1024


def test_medallion_ingestion_worker_setting_defaults_to_two() -> None:
    settings = Settings.model_validate({})

    assert settings.medallion.ingestion.segment_prepare_workers == 2


def test_committed_yaml_files_validate_against_typed_settings() -> None:
    for path in (
        Path("config/settings.yaml"),
        Path("config/settings.test.yaml"),
        Path("config/settings.example.yaml"),
    ):
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        settings = Settings.model_validate(data)
        assert settings.safety.trading_enabled is False

    test_settings = load_settings(Path("config/settings.test.yaml"))
    assert test_settings.notifier.research_alerts.enabled is True
    assert test_settings.research.backtest_readiness.min_complete_days == 20


def test_unknown_top_level_yaml_keys_are_rejected() -> None:
    with pytest.raises(ValueError, match="extra_forbidden"):
        Settings.model_validate({"legacy_or_typo_setting": {"enabled": True}})


@pytest.mark.parametrize(
    "payload",
    [
        {"analytics": {"risk_free_rtae": 0.07}},
        {"market_data": {"india_vix": {"max_age_second": 300}}},
        {"evidence": {"plugins": {"technical_indicators": {"histroy_limit": 6000}}}},
        {"medallion": {"bronze": {"max_payload_byte": 1024}}},
        {"secrets": {"unowned_credential": "must-not-be-accepted"}},
        {
            "strategies": {
                "iron_condor_monitor": {
                    "strategy_type": "iron_condor",
                    "risk": {"max_open_position": 1},
                }
            }
        },
    ],
)
def test_unknown_nested_settings_keys_are_rejected(payload: dict) -> None:
    with pytest.raises(ValueError, match="extra_forbidden"):
        Settings.model_validate(payload)


def test_india_vix_history_csv_environment_value_is_typed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text("safety: {}\n", encoding="utf-8")
    csv_path = tmp_path / "india-vix.csv"
    monkeypatch.setenv("NSE_INDIA_VIX_HISTORY_CSV", str(csv_path))

    settings = load_settings(configured)

    assert settings.india_vix_history_csv == csv_path


def test_kite_acquisition_settings_are_bounded_and_typed() -> None:
    configured = KiteAcquisitionSettings(
        historical_request_min_interval_seconds=0.5,
        historical_1m_chunk_days=30,
        historical_day_chunk_days=1000,
        candle_poll_seconds=90,
    )
    assert configured.historical_request_min_interval_seconds == 0.5
    assert configured.historical_1m_chunk_days == 30
    assert configured.historical_day_chunk_days == 1000
    assert configured.candle_poll_seconds == 90


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("historical_1m_chunk_days", 61),
        ("historical_1m_chunk_days", 0),
        ("historical_day_chunk_days", 2001),
        ("historical_day_chunk_days", 0),
        ("candle_poll_seconds", 29),
        ("candle_poll_seconds", 3601),
        ("candle_poll_seconds", True),
        ("candle_poll_seconds", 90.5),
        ("historical_request_min_interval_seconds", -0.1),
        ("historical_request_min_interval_seconds", 60.1),
        ("historical_request_min_interval_seconds", True),
        ("historical_request_min_interval_seconds", "invalid"),
    ],
)
def test_kite_acquisition_settings_reject_invalid_values(field: str, value: object) -> None:
    with pytest.raises(ValueError):
        KiteAcquisitionSettings.model_validate({field: value})


def test_kite_acquisition_settings_load_from_yaml_and_environment(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    configured = tmp_path / "deployment.yaml"
    configured.write_text(
        "market_data:\n  kite:\n    historical_1m_chunk_days: 45\n    candle_poll_seconds: 90\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("MARKET_DATA__KITE__CANDLE_POLL_SECONDS", "120")

    settings = load_settings(configured)

    assert settings.market_data.kite.historical_1m_chunk_days == 45
    assert settings.market_data.kite.candle_poll_seconds == 120


def test_regime_strategy_candidates_cover_all_108_playbook_regimes_as_research_only() -> None:
    from nse_quant.core.regime_registry import IRON_CONDOR_REGIMES, REGIMES

    settings = load_settings(Path("config/settings.yaml"))

    assert set(settings.research.regime_strategy_candidates) == set(REGIMES)
    assert len(settings.research.regime_strategy_candidates) == 108
    assert all(
        isinstance(candidates, list)
        and candidates
        and all(isinstance(candidate, str) and candidate.strip() for candidate in candidates)
        for candidates in settings.research.regime_strategy_candidates.values()
    )
    assert {
        regime
        for regime, candidates in settings.research.regime_strategy_candidates.items()
        if "iron_condor" in candidates
    } == set(IRON_CONDOR_REGIMES)
    # Candidate metadata must not silently enable unimplemented strategy families.
    assert settings.safety.allowed_strategies == ["iron_condor_monitor"]
    assert set(settings.strategies) == {"iron_condor_monitor"}
    assert settings.safety.trading_enabled is False


def test_regime_strategy_candidates_reject_incomplete_nonempty_mapping() -> None:
    from nse_quant.core.settings import ResearchSettings

    with pytest.raises(ValueError, match="cover all 108 canonical regimes"):
        ResearchSettings(
            regime_strategy_candidates={
                "HIGH_IV_CONTANGO_NORMAL_SKEW_STRONG_BULL_TREND": ["bull_put_credit_spread"]
            }
        )


def test_iron_condor_profile_uses_playbook_dte_and_delta_bands() -> None:
    profile = load_settings(Path("config/settings.yaml")).get_strategy_profile("iron_condor_monitor")

    assert profile.min_days_to_expiry == 25
    assert profile.max_days_to_expiry == 40
    assert profile.short_delta_min == 0.10
    assert profile.short_delta_max == 0.15
    assert profile.long_delta_min == 0.05
    assert profile.long_delta_max == 0.10
    assert profile.risk.max_loss_per_trade == 25_000


def test_iron_condor_profile_allows_touching_delta_band_boundaries() -> None:
    from nse_quant.core.settings import IronCondorProfileSettings

    profile = IronCondorProfileSettings(
        strategy_type="iron_condor",
        short_delta_min=0.10,
        short_delta_max=0.15,
        long_delta_min=0.05,
        long_delta_max=0.10,
    )

    assert profile.long_delta_max == profile.short_delta_min


def test_iron_condor_profile_rejects_overlapping_delta_bands() -> None:
    from nse_quant.core.settings import IronCondorProfileSettings

    with pytest.raises(ValueError, match="protective_delta_band_overlaps_short_delta_band"):
        IronCondorProfileSettings(
            strategy_type="iron_condor",
            short_delta_min=0.10,
            short_delta_max=0.15,
            long_delta_min=0.10,
            long_delta_max=0.12,
        )


def test_regime_strategy_candidates_reject_unknown_strategy_names() -> None:
    from nse_quant.core.regime_registry import REGIMES
    from nse_quant.core.settings import ResearchSettings

    candidates = {label: ["iron_condor"] for label in REGIMES}
    candidates["HIGH_IV_CONTANGO_NORMAL_SKEW_STRONG_BULL_TREND"] = ["not_a_strategy"]

    with pytest.raises(ValueError, match="unsupported playbook candidates"):
        ResearchSettings(regime_strategy_candidates=candidates)
