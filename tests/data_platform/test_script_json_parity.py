from __future__ import annotations

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from nse_quant.data_platform import json_codec


@pytest.mark.parametrize("indent", [None, 2])
@pytest.mark.parametrize("sort_keys", [False, True])
@pytest.mark.parametrize("fallback", [None, str])
def test_report_text_matches_stdlib(indent, sort_keys, fallback) -> None:
    data = {"z": ["₹", -0.0, 1e-7, 2**80], "a": {"b": True, "a": None}}
    if fallback:
        data["other"] = [datetime(2026, 1, 1), Decimal("1.20"), Path("reports")]
    expected = json.dumps(data, sort_keys=sort_keys, indent=indent, default=fallback)
    assert json_codec.dumps_pretty(data, sort_keys=sort_keys, indent=indent, default=fallback) == expected


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
def test_strict_reports_reject_nonfinite_values(value: float) -> None:
    data = {"nested": [value]}
    assert json_codec.dumps_pretty(data) == json.dumps(data, indent=2, sort_keys=True)
    with pytest.raises(ValueError):
        json_codec.dumps_pretty(data, allow_nan=False)


def test_medallion_export_digest_keeps_ascii_escapes() -> None:
    data = {"z": "₹", "a": [-0.0, 1e-7]}
    raw = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    assert json_codec.sha256_canonical(data, ensure_ascii=True) == hashlib.sha256(raw).hexdigest()
