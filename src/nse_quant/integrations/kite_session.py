"""Persistent Kite session helper.

Stores only the Kite access token locally under `.local/`. The access token is
sensitive and must never be committed to Git.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from nse_quant.core.constants import IST
from nse_quant.core.settings import get_settings
from nse_quant.integrations.kite_auth import get_authenticated_kite

logger = logging.getLogger(__name__)
SESSION_FILE = Path(".local/kite_session.json")


def _load_cached_token() -> str | None:
    if not SESSION_FILE.exists():
        return None
    try:
        payload = json.loads(SESSION_FILE.read_text(encoding="utf-8"))
        token = payload.get("access_token")
        saved_at = datetime.fromisoformat(payload["saved_at"]).astimezone(IST)
        if saved_at.date() != datetime.now(IST).date():
            logger.info("Cached Kite session expired (saved_date=%s)", saved_at.date())
            return None
        return str(token) if token else None
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as exc:
        logger.warning("Ignoring unreadable Kite session cache: %s", type(exc).__name__)
        return None


def _save_token(access_token: str) -> None:
    SESSION_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = SESSION_FILE.with_name(f"{SESSION_FILE.name}.tmp.{os.getpid()}.{uuid4().hex[:8]}")
    payload = json.dumps(
        {
            "access_token": access_token,
            "saved_at": datetime.now(IST).isoformat(),
        }
    )
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, SESSION_FILE)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def get_cached_kite(settings: Any | None = None) -> Any:
    """Return a Kite client, reusing today's access token when available."""
    from kiteconnect import KiteConnect

    settings = settings or get_settings()
    api_key = settings.secrets.kite_api_key
    if not api_key:
        raise ValueError("KITE_API_KEY is missing from .env")

    cached_token = _load_cached_token()
    if cached_token:
        kite = KiteConnect(api_key=api_key)
        kite.set_access_token(cached_token)
        try:
            kite.profile()
            logger.info("Reusing existing Kite session")
            return kite
        except Exception as exc:  # noqa: BLE001
            logger.warning("Cached Kite session invalid (%s); requesting new login", type(exc).__name__)

    kite = get_authenticated_kite(settings=settings)
    if getattr(kite, "access_token", None):
        _save_token(kite.access_token)
        logger.info("Saved new Kite session for reuse today")
    return kite
