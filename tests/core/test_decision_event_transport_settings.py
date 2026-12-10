import pytest
from pydantic import ValidationError

from nse_quant.core.settings import DecisionEventTransportSettings


def test_decision_event_transport_is_disabled_by_default() -> None:
    settings = DecisionEventTransportSettings()
    assert settings.enabled is False
    assert settings.host == "127.0.0.1"
    assert settings.port == 8767


def test_enabled_decision_event_transport_requires_shared_token() -> None:
    with pytest.raises(ValidationError, match="requires_DECISION_EVENT_TRANSPORT"):
        DecisionEventTransportSettings(enabled=True)


def test_decision_event_transport_accepts_urlsafe_shared_token() -> None:
    settings = DecisionEventTransportSettings(enabled=True, token="A" * 43)
    assert settings.token == "A" * 43


def test_decision_event_transport_rejects_non_loopback_host() -> None:
    with pytest.raises(ValidationError, match="loopback"):
        DecisionEventTransportSettings(host="0.0.0.0")
