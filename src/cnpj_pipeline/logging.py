"""Structured logging with run, stage, dataset and partition context."""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_RESERVED = {
    "name",
    "msg",
    "args",
    "levelname",
    "levelno",
    "pathname",
    "filename",
    "module",
    "exc_info",
    "exc_text",
    "stack_info",
    "lineno",
    "funcName",
    "created",
    "msecs",
    "relativeCreated",
    "thread",
    "threadName",
    "processName",
    "process",
    "taskName",
    "message",
    "asctime",
}


class JsonFormatter(logging.Formatter):
    """Render log records as one JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


class TextFormatter(logging.Formatter):
    """Compact human-readable formatter for local development."""

    def format(self, record: logging.LogRecord) -> str:
        context = []
        for key in ("run_id", "stage", "dataset", "partition"):
            value = getattr(record, key, None)
            if value is not None:
                context.append(f"{key}={value}")
        suffix = f" [{' '.join(context)}]" if context else ""
        base = f"{self.formatTime(record, '%Y-%m-%d %H:%M:%S')} {record.levelname:<8} {record.name}{suffix}"
        message = record.getMessage()
        if record.exc_info:
            message += "\n" + self.formatException(record.exc_info)
        return f"{base} {message}"


class ContextFilter(logging.Filter):
    """Attach the run id to every record that does not provide one."""

    def __init__(self, run_id: str | None) -> None:
        super().__init__()
        self.run_id = run_id

    def filter(self, record: logging.LogRecord) -> bool:
        if self.run_id and not getattr(record, "run_id", None):
            record.run_id = self.run_id
        return True


def setup_logging(
    *,
    log_format: str = "json",
    log_dir: Path | None = None,
    run_id: str | None = None,
    level: int = logging.INFO,
) -> logging.Logger:
    """Configure the root logger and return the pipeline logger."""

    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(level)

    formatter: logging.Formatter = TextFormatter() if log_format == "text" else JsonFormatter()
    context_filter = ContextFilter(run_id)

    stream_handler = logging.StreamHandler(sys.stderr)
    stream_handler.setFormatter(formatter)
    stream_handler.addFilter(context_filter)
    root.addHandler(stream_handler)

    if log_dir is not None:
        log_dir.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_dir / "pipeline.log", encoding="utf-8")
        file_handler.setFormatter(formatter)
        file_handler.addFilter(context_filter)
        root.addHandler(file_handler)

    # Keep third-party libraries reasonably quiet.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    return logging.getLogger("cnpj_pipeline")


def get_logger(name: str = "cnpj_pipeline") -> logging.Logger:
    return logging.getLogger(name)
