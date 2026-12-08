"""Shared filesystem and SQL helpers."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any

CHUNK_SIZE = 1024 * 1024


def sql_literal(value: str | Path | int | float) -> str:
    """Render a value as a single-quoted SQL literal."""

    return "'" + str(value).replace("'", "''") + "'"


def write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    """Write JSON atomically so a crash never leaves a partial file."""

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    temporary.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False, default=str) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def sha256_file(path: Path) -> str:
    """Return the hexadecimal SHA-256 of a file."""

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest()
