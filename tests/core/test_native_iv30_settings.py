from __future__ import annotations

import pytest
from pydantic import ValidationError

from nse_quant.core.settings import NativeIV30Settings, load_settings


def test_native_iv30_pin_pair_is_optional_but_atomic() -> None:
    assert NativeIV30Settings().observation_id is None

    with pytest.raises(ValidationError, match="must_be_configured_together"):
        NativeIV30Settings(observation_id="a" * 64)

    with pytest.raises(ValidationError, match="must_be_configured_together"):
        NativeIV30Settings(expected_sha256="b" * 64)


@pytest.mark.parametrize(
    "values",
    [
        {"observation_id": "A" * 64, "expected_sha256": "b" * 64},
        {"observation_id": "a" * 63, "expected_sha256": "b" * 64},
        {"observation_id": "a" * 64, "expected_sha256": "not-a-hash"},
    ],
)
def test_native_iv30_rejects_invalid_exact_pins(values: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="native_iv30_pins_must_be_lowercase_sha256"):
        NativeIV30Settings(**values)


def test_native_iv30_pin_pair_loads_from_nested_environment(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    observation_id = "c" * 64
    expected_sha256 = "d" * 64
    monkeypatch.setenv("NATIVE_IV30__OBSERVATION_ID", observation_id)
    monkeypatch.setenv("NATIVE_IV30__EXPECTED_SHA256", expected_sha256)
    config_path = tmp_path / "settings.yaml"
    config_path.write_text("safety: {}\\n", encoding="utf-8")

    settings = load_settings(config_path)

    assert settings.native_iv30.observation_id == observation_id
    assert settings.native_iv30.expected_sha256 == expected_sha256
