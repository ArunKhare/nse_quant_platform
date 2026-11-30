"""Owner-managed exact replay provider for native Black-76 IV30.

This adapter never discovers a latest row or opens a database by path. The
caller supplies connection factories owned by the appropriate data service.
Each call reads one explicitly pinned Silver recording and replays it against
its retained Bronze evidence before exposing the observation envelope.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import datetime
from typing import Any

from nse_quant.data_platform import native_surface_recording as recording

ConnectionFactory = Callable[[], AbstractContextManager[Any]]


class NativeSurfaceIV30Provider:
    """Replay one immutable native surface recording per decision request."""

    def __init__(
        self,
        *,
        bronze_reader: ConnectionFactory | None = None,
        silver_reader: ConnectionFactory | None = None,
        observation_id: str,
        expected_sha256: str,
        medallion_reader: ConnectionFactory | None = None,
    ) -> None:
        self._medallion_reader: ConnectionFactory | None = medallion_reader
        if not isinstance(observation_id, str) or len(observation_id) != 64:
            raise ValueError("EXACT_SURFACE_OBSERVATION_ID_REQUIRED")
        if not isinstance(expected_sha256, str) or len(expected_sha256) != 64:
            raise ValueError("EXACT_SURFACE_SHA256_REQUIRED")
        if any(character not in "0123456789abcdef" for character in observation_id + expected_sha256):
            raise ValueError("EXACT_SURFACE_SHA256_REQUIRED")
        if medallion_reader is not None:
            if bronze_reader is not None or silver_reader is not None:
                raise ValueError("MEDALLION_READER_CANNOT_MIX_SEPARATE_FACTORIES")
            self._medallion_reader = medallion_reader
            self._bronze_reader = None
            self._silver_reader = None
        else:
            if bronze_reader is None or silver_reader is None:
                raise ValueError("BRONZE_AND_SILVER_READERS_REQUIRED")
            self._medallion_reader = None
            self._bronze_reader = bronze_reader
            self._silver_reader = silver_reader
        self.observation_id = observation_id
        self.expected_sha256 = expected_sha256

    def __call__(self, underlying: str, decision_as_of: datetime) -> dict[str, Any]:
        """Return only a replay-verified envelope matching the requested symbol."""
        if not isinstance(underlying, str) or not underlying.strip():
            raise ValueError("SURFACE_UNDERLYING_REQUIRED")
        if (
            not isinstance(decision_as_of, datetime)
            or decision_as_of.tzinfo is None
            or decision_as_of.utcoffset() is None
        ):
            raise ValueError("DECISION_CLOCK_MUST_BE_TIMEZONE_AWARE")
        if self._medallion_reader is not None:
            with self._medallion_reader() as medallion:
                document, job_id = recording.read_recording_metadata(
                    medallion,
                    observation_id=self.observation_id,
                    expected_sha256=self.expected_sha256,
                )
                replayed = recording.replay_medallion(
                    medallion,
                    observation_id=self.observation_id,
                    expected_sha256=self.expected_sha256,
                )
        else:
            assert self._bronze_reader is not None and self._silver_reader is not None
            with self._bronze_reader() as bronze, self._silver_reader() as silver:
                document, job_id = recording.read_recording_metadata(
                    silver,
                    observation_id=self.observation_id,
                    expected_sha256=self.expected_sha256,
                )
                replayed = recording.replay(
                    bronze,
                    silver,
                    observation_id=self.observation_id,
                    expected_sha256=self.expected_sha256,
                )
        retained_bundle = document.get("bundle")
        retained_result = retained_bundle.get("result") if isinstance(retained_bundle, dict) else None
        if not isinstance(retained_result, dict) or retained_result != replayed:
            raise ValueError("SURFACE_REPLAY_RESULT_DIFFERS_FROM_RETAINED_BUNDLE")
        if replayed.get("underlying") != underlying:
            raise ValueError("SURFACE_REPLAY_UNDERLYING_MISMATCH")
        if replayed.get("decision_eligibility_asserted") is not False:
            raise ValueError("SURFACE_DECISION_AUTHORITY_MUST_REMAIN_FALSE")
        return {
            "result": replayed,
            "replayed": True,
            "observation_id": self.observation_id,
            "surface_sha256": self.expected_sha256,
            "recording_job_id": job_id,
        }
