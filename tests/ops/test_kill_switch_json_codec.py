from __future__ import annotations

import json

from nse_quant.ops.kill_switch import KillSwitch


def test_kill_switch_round_trips_state_through_shared_json_codec(tmp_path) -> None:
    path = tmp_path / "kill_switch.json"
    switch = KillSwitch(path)

    switch.activate("operator_test")

    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["active"] is True
    assert payload["reason"] == "operator_test"
    assert switch.status() == payload
    assert switch.is_active() is True

    switch.reset("operator_reset")

    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["active"] is False
    assert payload["reason"] == "operator_reset"
    assert switch.is_active() is False


def test_kill_switch_fails_closed_for_invalid_or_non_object_json(tmp_path) -> None:
    path = tmp_path / "kill_switch.json"
    switch = KillSwitch(path)

    path.write_text("{invalid", encoding="utf-8")
    assert switch.is_active() is False

    path.write_text('["not", "an", "object"]', encoding="utf-8")
    assert switch.status() == {
        "active": False,
        "reason": None,
        "updated_at": None,
    }
