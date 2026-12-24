"""Create deterministic manifests for vectorbt backtest runs."""

from __future__ import annotations

from typing import Any

from nse_quant.data_platform.json_codec import canonical_utf8_bytes, sha256_hex


def canonical_bytes(value: Any) -> bytes:
    return canonical_utf8_bytes(value)


def build_manifest(
    *,
    strategy: str,
    underlying: str,
    input_hash: str,
    parameters: dict[str, Any],
    result: dict[str, Any],
) -> dict[str, Any]:
    """Build a content-addressed vectorbt backtest manifest."""
    manifest = {
        "version": "vectorbt_backtest_manifest@1",
        "strategy": strategy,
        "underlying": underlying,
        "input_sha256": input_hash,
        "parameters": parameters,
        "result": result,
        "decision_eligibility_asserted": False,
    }

    return {
        **manifest,
        "manifest_sha256": sha256_hex(canonical_bytes(manifest)),
    }
