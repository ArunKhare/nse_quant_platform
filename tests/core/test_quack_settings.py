import pytest
from pydantic import ValidationError

from nse_quant.core.settings import QuackSettings, Settings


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
