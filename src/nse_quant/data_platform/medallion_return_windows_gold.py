"""Native Medallion research return windows over canonical provider-candle Silver.

This module deliberately has no imports from the legacy market/return/window
calculation or publication packages. Its outputs are research analytics only.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from fractions import Fraction
from typing import Any, cast

VERSION = "medallion-return-windows-gold@1"
COMMAND = "medallion.publish_return_windows_gold@1"
MAX_ROWS = 16000
MAX_PAYLOAD_BYTES = 32 * 1024 * 1024
MAX_RATIONAL_BITS = 8192


class ReturnWindowsGoldRejected(ValueError):
    """Native return-window Gold cannot be built, read, or replayed."""


@dataclass(frozen=True)
class ReturnWindowPolicy:
    window_returns: int
    cadence_microseconds: int

    def __post_init__(self) -> None:
        if (
            type(self.window_returns) is not int
            or not 2 <= self.window_returns <= 256
            or type(self.cadence_microseconds) is not int
            or not 1 <= self.cadence_microseconds <= 86_400_000_000
        ):
            raise ReturnWindowsGoldRejected("EXPLICIT_BOUNDED_RETURN_WINDOW_POLICY_REQUIRED")


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _pin(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def _bounded(value: Fraction) -> Fraction:
    if max(abs(value.numerator).bit_length(), value.denominator.bit_length()) > MAX_RATIONAL_BITS:
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_RATIONAL_RESOURCE_BOUND")
    return value


def _ratio(value: Fraction) -> dict[str, str]:
    value = _bounded(value)
    return {"numerator": str(value.numerator), "denominator": str(value.denominator)}


def initialize_return_windows_gold(conn: Any) -> None:
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "gold"."return_windows_schema_versions" '
        '(version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL)'
    )
    versions = conn.execute(
        'SELECT version, definition FROM "gold"."return_windows_schema_versions"'
    ).fetchall()
    if versions and versions != [(1, VERSION)]:
        raise ReturnWindowsGoldRejected("RETURN_WINDOWS_GOLD_SCHEMA_UNSUPPORTED")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS "gold"."return_windows_builds" (
            build_id VARCHAR PRIMARY KEY,
            version VARCHAR NOT NULL,
            symbol VARCHAR NOT NULL,
            instrument_token BIGINT NOT NULL,
            policy BLOB NOT NULL,
            as_of TIMESTAMPTZ NOT NULL,
            evaluated_at TIMESTAMPTZ NOT NULL,
            knowledge_cutoff TIMESTAMPTZ NOT NULL,
            source_manifest_sha256 VARCHAR NOT NULL,
            source_pins BLOB NOT NULL,
            payload BLOB NOT NULL,
            payload_sha256 VARCHAR NOT NULL,
            source_row_count BIGINT NOT NULL,
            job_id VARCHAR NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            decision_eligibility_asserted BOOLEAN NOT NULL DEFAULT FALSE
        )
        """
    )
    expected = (
        "build_id", "version", "symbol", "instrument_token", "policy", "as_of",
        "evaluated_at", "knowledge_cutoff", "source_manifest_sha256", "source_pins",
        "payload", "payload_sha256", "source_row_count", "job_id", "published_at",
        "decision_eligibility_asserted",
    )
    actual = tuple(
        str(row[1]) for row in conn.execute(
            "PRAGMA table_info('gold.return_windows_builds')"
        ).fetchall()
    )
    if actual != expected:
        raise ReturnWindowsGoldRejected("RETURN_WINDOWS_GOLD_SCHEMA_UNSUPPORTED")
    if not versions:
        if conn.execute('SELECT 1 FROM "gold"."return_windows_builds" LIMIT 1').fetchone():
            raise ReturnWindowsGoldRejected("RETURN_WINDOWS_GOLD_PARTIAL_SCHEMA_NOT_ADOPTABLE")
        conn.execute(
            'INSERT INTO "gold"."return_windows_schema_versions" VALUES (1, ?)', [VERSION]
        )


def _source_rows(
    conn: Any, *, symbol: str, instrument_token: int, as_of: datetime
) -> list[tuple[Any, ...]]:
    rows = conn.execute(
        """
        SELECT source_observation_id, revision_id, capture_event_id, envelope_hash,
               payload_hash, capture_session_id, source_record_id, source, candle_ts,
               received_at, recorded_at, job_id, source_payload,
               open, high, low, close, volume
        FROM "silver"."market_candles_1m"
        WHERE symbol = ? AND instrument_token = ? AND "interval" = '1m'
          AND source IS NOT NULL AND origin_kind = 'historical_import'
          AND publication_asserted = FALSE AND decision_eligibility_asserted = FALSE
          AND candle_ts < (? - INTERVAL '1 minute') AND recorded_at <= ?
        QUALIFY row_number() OVER (
            PARTITION BY source_observation_id ORDER BY recorded_at DESC, revision_id DESC
        ) = 1
        ORDER BY candle_ts, source_observation_id
        LIMIT ?
        """,
        [symbol, instrument_token, as_of, as_of, MAX_ROWS + 1],
    ).fetchall()
    if len(rows) > MAX_ROWS:
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_SOURCE_ROW_BOUND_EXCEEDED")
    return rows


def _build_content(
    conn: Any, *, symbol: str, instrument_token: int, policy: ReturnWindowPolicy,
    as_of: datetime,
) -> tuple[bytes, bytes, str, datetime, int]:
    rows = _source_rows(conn, symbol=symbol, instrument_token=instrument_token, as_of=as_of)
    if not rows:
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_SOURCE_HISTORY_UNAVAILABLE")

    observations: list[dict[str, Any]] = []
    source_pins: list[tuple[str, ...]] = []
    for row in rows:
        (
            source_id, revision_id, event_id, envelope_hash, payload_hash,
            capture_session_id, source_record_id, source_name, candle_ts, received_at,
            recorded_at, source_job_id, source_payload, opened, high, low, close, volume,
        ) = row
        if (
            any(
                not _pin(value)
                for value in (source_id, revision_id, event_id, envelope_hash, payload_hash)
            )
            or not isinstance(capture_session_id, str) or not capture_session_id
            or not isinstance(source_record_id, str) or not source_record_id
            or not isinstance(source_name, str) or not source_name
            or not isinstance(source_job_id, str) or not source_job_id
            or not isinstance(source_payload, (bytes, bytearray))
            or _sha(bytes(source_payload)) != payload_hash
            or not isinstance(candle_ts, datetime) or candle_ts.utcoffset() is None
            or not isinstance(received_at, datetime) or received_at.utcoffset() is None
            or not isinstance(recorded_at, datetime) or recorded_at.utcoffset() is None
            or type(volume) is not int or volume < 0
        ):
            raise ReturnWindowsGoldRejected("RETURN_WINDOW_SOURCE_LINEAGE_INVALID")
        if any(
            isinstance(value, bool) or not isinstance(value, (int, float))
            for value in (opened, high, low, close)
        ):
            raise ReturnWindowsGoldRejected("RETURN_WINDOW_SOURCE_OHLC_INVALID")
        prices = tuple(float(value) for value in (opened, high, low, close))
        open_value, high_value, low_value, close_value = prices
        if (
            any(not math.isfinite(value) or value <= 0 for value in prices)
            or high_value < max(open_value, close_value, low_value)
            or low_value > min(open_value, close_value, high_value)
        ):
            raise ReturnWindowsGoldRejected("RETURN_WINDOW_SOURCE_OHLC_INVALID")
        ts = candle_ts.astimezone(UTC)
        observations.append({"ts": ts, "close": close_value, "source_id": source_id})
        source_pins.append((
            source_id, revision_id, event_id, envelope_hash, payload_hash,
            capture_session_id, source_record_id, source_name, ts.isoformat(),
            received_at.astimezone(UTC).isoformat(),
            recorded_at.astimezone(UTC).isoformat(), source_job_id,
        ))

    if len({item["ts"] for item in observations}) != len(observations):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_DUPLICATE_CANDLE_TIMESTAMP")
    if observations != sorted(observations, key=lambda item: item["ts"]):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_SOURCE_ORDER_INVALID")

    output: list[dict[str, Any]] = []
    cadence = timedelta(microseconds=policy.cadence_microseconds)
    for index, current in enumerate(observations):
        start = max(0, index - policy.window_returns)
        selected = observations[start:index + 1]
        reasons: list[str] = []
        if len(selected) != policy.window_returns + 1:
            reasons.append("INSUFFICIENT_RETAINED_OBSERVATIONS")
        if any(
            selected[position]["ts"] - selected[position - 1]["ts"] != cadence
            for position in range(1, len(selected))
        ):
            reasons.append("ELAPSED_CADENCE_MISMATCH")
        total: Fraction | None = None
        average: Fraction | None = None
        if not reasons:
            total = Fraction(0)
            for position in range(1, len(selected)):
                previous = Fraction.from_float(float(selected[position - 1]["close"]))
                latest = Fraction.from_float(float(selected[position]["close"]))
                if previous <= 0 or latest <= 0:
                    reasons.append("NONPOSITIVE_CLOSE_IN_WINDOW")
                    break
                simple_return = _bounded(latest / previous - 1)
                total = _bounded(total + _bounded(simple_return * simple_return))
            if not reasons:
                average = _bounded(total / policy.window_returns)
        output.append({
            "source_ordinal": index,
            "source_observation_id": current["source_id"],
            "event_ts": current["ts"].isoformat(),
            "status": "COMPUTED_RESEARCH_WINDOW" if not reasons else "UNAVAILABLE",
            "reason_codes": reasons,
            "window_returns": policy.window_returns,
            "observed_close_count": len(selected),
            "member_source_observation_ids": [
                item["source_id"] for item in selected
            ],
            "sum_squared_simple_returns": (
                _ratio(total) if total is not None and not reasons else None
            ),
            "mean_squared_simple_returns": (
                _ratio(average) if average is not None and not reasons else None
            ),
            "authoritative_market_coverage_verified": False,
            "decision_eligibility_asserted": False,
        })

    pins_bytes = _canonical(source_pins)
    manifest = _sha(pins_bytes)
    knowledge_cutoff = max(datetime.fromisoformat(item[10]) for item in source_pins)
    payload = _canonical({
        "version": VERSION,
        "instrument": f"NSE:{symbol}",
        "instrument_token": instrument_token,
        "as_of": as_of.astimezone(UTC).isoformat(),
        "knowledge_cutoff": knowledge_cutoff.isoformat(),
        "policy": asdict(policy),
        "source_interval": "1m",
        "source_manifest_sha256": manifest,
        "observations": output,
        "semantics": "FIXED_ELAPSED_SIMPLE_RETURN_SQUARES_NOT_ANNUALIZED_RV",
        "publication_asserted": False,
        "decision_eligibility_asserted": False,
    })
    if len(payload) > MAX_PAYLOAD_BYTES or len(pins_bytes) > MAX_PAYLOAD_BYTES:
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_OUTPUT_BYTE_BOUND")
    return payload, pins_bytes, manifest, knowledge_cutoff, len(source_pins)


def publish_return_windows_gold(
    conn: Any, *, symbol: str, instrument_token: int, policy: ReturnWindowPolicy,
    as_of: datetime, evaluated_at: datetime, actor_id: str, code_revision: str,
    _persist: bool = True,
) -> dict[str, object]:
    if (
        not isinstance(symbol, str) or not symbol or symbol != symbol.strip()
        or symbol != symbol.upper() or type(instrument_token) is not int or instrument_token <= 0
        or type(policy) is not ReturnWindowPolicy
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_REQUEST_INVALID")
    policy = ReturnWindowPolicy(**asdict(policy))
    if (
        not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None
        or not isinstance(evaluated_at, datetime) or evaluated_at.tzinfo is None
        or evaluated_at.utcoffset() is None
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_AWARE_CLOCKS_REQUIRED")
    cutoff, evaluated = as_of.astimezone(UTC), evaluated_at.astimezone(UTC)
    if evaluated < cutoff:
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_EVALUATION_PRECEDES_AS_OF")
    if (
        not isinstance(actor_id, str) or not actor_id.strip()
        or not isinstance(code_revision, str)
        or re.fullmatch(r"[a-f0-9]{40}", code_revision) is None
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_AUDIT_IDENTITY_REQUIRED")
    if _persist:
        initialize_return_windows_gold(conn)
    payload, pins_bytes, manifest, knowledge_cutoff, row_count = _build_content(
        conn, symbol=symbol, instrument_token=instrument_token, policy=policy, as_of=cutoff
    )
    payload_sha = _sha(payload)
    build_id = _sha(_canonical([
        VERSION, symbol, instrument_token, asdict(policy), cutoff.isoformat(),
        manifest, payload_sha,
    ]))
    if not _persist:
        return {
            "status": "BUILT_FOR_REPLAY", "build_id": build_id,
            "payload_sha256": payload_sha, "source_manifest_sha256": manifest,
            "decision_eligibility_asserted": False,
        }
    existing = conn.execute(
        'SELECT payload_sha256, source_manifest_sha256 '
        'FROM "gold"."return_windows_builds" WHERE build_id=?',
        [build_id],
    ).fetchone()
    if existing is not None:
        if existing != (payload_sha, manifest):
            raise ReturnWindowsGoldRejected("RETURN_WINDOW_IMMUTABLE_BUILD_CONFLICT")
        return {"status": "ALREADY_PUBLISHED", "build_id": build_id,
                "payload_sha256": payload_sha, "decision_eligibility_asserted": False}
    from nse_quant.data_platform.audit import AuditLedger
    ledger = AuditLedger(conn)
    job_id = ledger.plan_job(
        command_name=COMMAND, actor_id=actor_id,
        scope_ref=f"NSE:{symbol}:return-window:{build_id}",
        code_revision=code_revision, config_hash=manifest,
    )
    with ledger.execution(job_id):
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                'INSERT INTO "gold"."return_windows_builds" '
            'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,FALSE)',
                [build_id, VERSION, symbol, instrument_token, _canonical(asdict(policy)),
                 cutoff, evaluated, knowledge_cutoff, manifest, pins_bytes, payload,
                 payload_sha, row_count, job_id, datetime.now(UTC)],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
    return {
        "status": "PUBLISHED", "build_id": build_id,
        "payload_sha256": payload_sha, "source_manifest_sha256": manifest,
        "source_row_count": row_count, "job_id": job_id,
        "decision_eligibility_asserted": False,
    }


def read_return_windows_gold(conn: Any, *, build_id: str) -> dict[str, object]:
    if not _pin(build_id):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_BUILD_ID_INVALID")
    row = conn.execute(
        """
        SELECT version, symbol, instrument_token, policy, as_of, evaluated_at,
               knowledge_cutoff, source_manifest_sha256, source_pins, payload,
               payload_sha256, source_row_count, job_id, published_at,
               decision_eligibility_asserted
        FROM "gold"."return_windows_builds" WHERE build_id=?
        """,
        [build_id],
    ).fetchone()
    if row is None:
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_BUILD_NOT_FOUND")
    (version, symbol, token, policy, as_of, evaluated, knowledge, manifest,
     pins, payload, payload_sha, count, job_id, published, eligible) = row
    raw_payload, raw_pins = bytes(payload), bytes(pins)
    if (
        version != VERSION or _sha(raw_payload) != payload_sha
        or _sha(raw_pins) != manifest or eligible is not False
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_INTEGRITY_FAILURE")
    try:
        document = json.loads(raw_payload)
        policy_doc = json.loads(bytes(policy))
        pin_rows = json.loads(raw_pins)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError, IndexError):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_INTEGRITY_FAILURE") from None
    if (
        not isinstance(document, dict)
        or not isinstance(policy_doc, dict)
        or not isinstance(pin_rows, list)
        or len(pin_rows) != count
        or not pin_rows
        or any(not isinstance(item, list) or len(item) != 12 for item in pin_rows)
        or max(datetime.fromisoformat(item[10]) for item in pin_rows) != knowledge
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_INTEGRITY_FAILURE")
    audit = conn.execute(
        """
        SELECT command_name, scope_ref, config_hash,
               (SELECT state FROM "medallion_audit"."job_events" e
                WHERE e.job_id=j.job_id ORDER BY event_index DESC LIMIT 1)
        FROM "medallion_audit"."jobs" j WHERE job_id=?
        """,
        [job_id],
    ).fetchone()
    if audit != (
        COMMAND, f"NSE:{symbol}:return-window:{build_id}", manifest, "SUCCEEDED"
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_AUDIT_NOT_SUCCEEDED")
    expected_build_id = _sha(_canonical([
        VERSION, symbol, token, policy_doc, as_of.astimezone(UTC).isoformat(),
        manifest, payload_sha,
    ]))
    if (
        expected_build_id != build_id
        or document.get("version") != VERSION
        or document.get("source_manifest_sha256") != manifest
        or document.get("decision_eligibility_asserted") is not False
        or document.get("policy") != policy_doc
        or document.get("instrument") != f"NSE:{symbol}"
        or document.get("instrument_token") != token
        or document.get("as_of") != as_of.astimezone(UTC).isoformat()
        or document.get("knowledge_cutoff") != knowledge.astimezone(UTC).isoformat()
        or not isinstance(published, datetime)
        or published.utcoffset() is None
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_INTEGRITY_FAILURE")
    return {
        "build_id": build_id, "version": version, "symbol": symbol,
        "instrument_token": token, "policy": policy_doc, "as_of": as_of,
        "evaluated_at": evaluated, "knowledge_cutoff": knowledge,
        "source_manifest_sha256": manifest, "source_row_count": count,
        "source_pins": pin_rows, "payload": document, "payload_sha256": payload_sha,
        "job_id": job_id, "published_at": published,
        "decision_eligibility_asserted": False,
    }


def replay_return_windows_gold(
    conn: Any, *, build_id: str, actor_id: str, code_revision: str,
) -> dict[str, object]:
    stored = read_return_windows_gold(conn, build_id=build_id)
    symbol = stored["symbol"]
    instrument_token = stored["instrument_token"]
    policy_doc = stored["policy"]
    as_of = stored["as_of"]
    evaluated_at = stored["evaluated_at"]
    if (
        type(symbol) is not str
        or type(instrument_token) is not int
        or type(policy_doc) is not dict
        or set(policy_doc) != {"window_returns", "cadence_microseconds"}
        or type(policy_doc["window_returns"]) is not int
        or type(policy_doc["cadence_microseconds"]) is not int
        or not isinstance(as_of, datetime)
        or not isinstance(evaluated_at, datetime)
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_STORED_BUILD_TYPE_INVALID")
    policy_values = cast(dict[str, int], policy_doc)
    rebuilt = publish_return_windows_gold(
        conn,
        symbol=symbol,
        instrument_token=instrument_token,
        policy=ReturnWindowPolicy(**policy_values),
        as_of=as_of,
        evaluated_at=evaluated_at,
        actor_id=actor_id,
        code_revision=code_revision,
        _persist=False,
    )
    if (
        rebuilt["build_id"] != build_id
        or rebuilt["payload_sha256"] != stored["payload_sha256"]
        or rebuilt["source_manifest_sha256"] != stored["source_manifest_sha256"]
    ):
        raise ReturnWindowsGoldRejected("RETURN_WINDOW_REPLAY_MISMATCH")
    return {
        "status": "REPLAYED", "build_id": build_id,
        "decision_eligibility_asserted": False,
    }
