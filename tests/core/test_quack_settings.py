import pytest
from pydantic import ValidationError

from nse_quant.core.settings import NativeSurfaceQuackSettings, QuackSettings, Settings


def test_quack_is_disabled_by_default() -> None:
    settings = QuackSettings()

    assert settings.enabled is False
    assert settings.token is None


def test_enabled_quack_requires_a_shared_url_safe_token() -> None:
    with pytest.raises(ValidationError, match="quack_enabled_requires_QUACK__TOKEN"):
        QuackSettings(enabled=True)

    settings = QuackSettings(enabled=True, token="A" * 43)
    assert settings.enabled is True


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"port": 80}, "port"),
        ({"threads": 0}, "threads"),
        ({"threads": 33}, "threads"),
        ({"threads": True}, "threads"),
        ({"memory_limit": "unlimited"}, "quack_memory_limit"),
        ({"token": "short"}, "quack_token"),
    ],
)
def test_quack_settings_reject_unbounded_runtime_configuration(values: dict, message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        QuackSettings(**values)



def test_settings_reads_quack_token_from_nested_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    token = "B" * 43
    monkeypatch.setenv("QUACK__ENABLED", "true")
    monkeypatch.setenv("QUACK__TOKEN", token)

    settings = Settings(_env_file=None)

    assert settings.quack.token == token



def test_native_surface_quack_is_disabled_by_default_and_requires_its_own_token() -> None:
    settings = NativeSurfaceQuackSettings()
    assert settings.enabled is False
    assert settings.port == 8766
    assert settings.token is None

    with pytest.raises(ValidationError, match="native_surface_quack_enabled_requires"):
        NativeSurfaceQuackSettings(enabled=True)

    enabled = NativeSurfaceQuackSettings(enabled=True, token="C" * 43)
    assert enabled.enabled is True


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"port": 8765}, "port"),
        ({"threads": 0}, "threads"),
        ({"memory_limit": "unlimited"}, "native_surface_quack_memory_limit"),
        ({"token": "short"}, "native_surface_quack_token"),
    ],
)
def test_native_surface_quack_rejects_invalid_runtime_configuration(values: dict, message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        NativeSurfaceQuackSettings(**values)


def test_native_surface_quack_reads_dedicated_nested_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    token = "D" * 43
    monkeypatch.setenv("NATIVE_SURFACE_QUACK__ENABLED", "true")
    monkeypatch.setenv("NATIVE_SURFACE_QUACK__TOKEN", token)

    settings = Settings(_env_file=None)

    assert settings.native_surface_quack.enabled is True
    assert settings.native_surface_quack.token == token
