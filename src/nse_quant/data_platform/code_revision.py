"""Resolve the immutable Git revision associated with a capture process."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path


def resolve_code_revision() -> str:
    """Return the checked-out 40-character Git commit SHA.

    Capture lineage requires an exact source revision. If the process is not
    running from a Git checkout, fail closed rather than inventing a revision.
    """
    repository_root = Path(__file__).resolve().parents[3]
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--verify", "HEAD^{commit}"],
            cwd=repository_root,
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError("CAPTURE_CODE_REVISION_UNAVAILABLE") from exc

    revision = result.stdout.strip().lower()
    if re.fullmatch(r"[0-9a-f]{40}", revision) is None:
        raise ValueError("CAPTURE_CODE_REVISION_INVALID")
    return revision
