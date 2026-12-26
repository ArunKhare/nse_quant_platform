from __future__ import annotations

import json

import pytest

from nse_quant.data_platform.json_codec import (
    JSONDecodeError,
    canonical_hash_bytes,
    dumps_bytes,
    dumps_str,
    loads,
)


@pytest.mark.parametrize("ensure_ascii", [True, False])
def test_canonical_hash_bytes_matches_stdlib_exactly(ensure_ascii: bool) -> None:
    value = {
        "unicode": "₹ café 漢字",
        "float": 1.0000000000000002,
        "negative_zero": -0.0,
        "scientific": 1e-7,
        "nested": [{"z": 1, "a": 2.0}],
    }
    expected = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=ensure_ascii,
        allow_nan=False,
    ).encode("utf-8")
    assert canonical_hash_bytes(value, ensure_ascii=ensure_ascii) == expected


def test_canonical_hash_bytes_preserves_stdlib_non_string_key_coercion() -> None:
    assert canonical_hash_bytes({1: "one"}) == b'{"1":"one"}'


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_canonical_hash_bytes_rejects_non_finite_numbers(value: float) -> None:
    with pytest.raises(ValueError):
        canonical_hash_bytes({"value": value})


def test_orjson_codec_round_trips_text_bytes_and_memoryview() -> None:
    document = {"symbol": "NIFTY", "price": 101.25}
    encoded = dumps_bytes(document, sort_keys=True)
    assert isinstance(encoded, bytes)
    assert loads(encoded) == document
    assert loads(memoryview(encoded)) == document
    assert loads(dumps_str(document, sort_keys=True)) == document


def test_orjson_codec_exposes_compatible_decode_error_type() -> None:
    with pytest.raises(JSONDecodeError):
        loads(b'{"unterminated":')


def test_loads_supports_strict_stdlib_decode_hooks() -> None:
    def unique_pairs(items: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate key")
            result[key] = value
        return result

    def reject_constant(value: str) -> object:
        raise ValueError(f"non-finite constant: {value}")

    assert loads('{"value":1}', object_pairs_hook=unique_pairs) == {"value": 1}
    with pytest.raises(ValueError, match="duplicate key"):
        loads('{"value":1,"value":2}', object_pairs_hook=unique_pairs)
    with pytest.raises(ValueError, match="non-finite constant"):
        loads('{"value":NaN}', parse_constant=reject_constant)
