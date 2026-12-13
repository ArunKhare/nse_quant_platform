"""Persistent kill switch."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from nse_quant.data_platform.json_codec import JSONDecodeError, dumps_str, loads


class KillSwitch:
    def __init__(self, path: str | Path | None = None) -> None:
        # settings = get_settings()
        self.path = Path(path or Path(".local/kill_switch.json"))
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def _read(self) -> dict[str, object]:
        if not self.path.exists():
            return {"active": False, "reason": None, "updated_at": None}

        try:
            payload = loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                return {"active": False, "reason": None, "updated_at": None}
            return payload
        except (OSError, JSONDecodeError):
            return {"active": False, "reason": None, "updated_at": None}

    def _write(self, active: bool, reason: str) -> None:
        self.path.write_text(
            dumps_str(
                {
                    "active": active,
                    "reason": reason,
                    "updated_at": datetime.now(UTC).isoformat(),
                }
            ),
            encoding="utf-8",
        )

    def activate(self, reason: str = "manual_activation") -> None:
        self._write(True, reason)

    def reset(self, reason: str = "manual_reset") -> None:
        self._write(False, reason)

    def is_active(self) -> bool:
        return bool(self._read().get("active", False))

    def status(self) -> dict[str, object]:
        return self._read()
