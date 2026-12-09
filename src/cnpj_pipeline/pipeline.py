"""Pipeline orchestration: bronze -> silver (per partition) -> gold -> serving database."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any

from .config import DATASETS, Settings
from .download import ingest_bronze
from .gold import ALL_PARTITIONS, run_gold
from .load import check_replacement, run_load
from .logging import get_logger
from .silver import run_silver
from .utils import write_json_atomic

logger = get_logger(__name__)


def run_bronze(settings: Settings) -> list[dict[str, Any]]:
    """Ingest every configured dataset and partition into bronze."""

    manifests: list[dict[str, Any]] = []
    for partition in settings.partitions:
        for dataset in DATASETS:
            manifests.append(ingest_bronze(settings, dataset, partition))
    return manifests


def run_pipeline(settings: Settings, allow_partial: bool = False) -> dict[str, Any]:
    """Run the full medallion pipeline and return a run summary."""

    settings.ensure_directories()
    started = time.monotonic()
    started_at = datetime.now(tz=UTC)

    complete = tuple(sorted(settings.partitions)) == ALL_PARTITIONS
    check_replacement(settings, complete, allow_partial)

    partitions: list[dict[str, Any]] = []
    for partition in settings.partitions:
        logger.info(
            "partition pipeline started",
            extra={"stage": "pipeline", "partition": partition},
        )
        manifests = [ingest_bronze(settings, dataset, partition) for dataset in DATASETS]
        silver_report = run_silver(settings, partition)
        partitions.append(
            {
                "partition": partition,
                "bronze": {
                    item["dataset"]: {
                        "rows": item.get("rows"),
                        "member_name": item.get("member_name"),
                        "zip_bytes": item.get("zip_bytes"),
                    }
                    for item in manifests
                },
                "silver": silver_report["datasets"],
            }
        )

    gold_summary = run_gold(settings)
    load_summary = run_load(settings, allow_partial=allow_partial)

    summary = {
        "run_id": settings.run_id,
        "pipeline_version": settings.version,
        "status": "success",
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(tz=UTC).isoformat(),
        "duration_seconds": round(time.monotonic() - started, 3),
        "source_mode": settings.source_mode,
        "partitions": list(settings.partitions),
        "complete": gold_summary["complete"],
        "config": {
            "duckdb_memory_limit": settings.duckdb_memory_limit,
            "duckdb_threads": settings.duckdb_threads,
            "reject_ratio_limit": settings.reject_ratio_limit,
        },
        "partition_results": partitions,
        "gold": gold_summary,
        "load": load_summary,
    }
    write_json_atomic(settings.run_logs_dir / "run_summary.json", summary)
    logger.info(
        "pipeline finished",
        extra={
            "stage": "pipeline",
            "rows_loaded": load_summary["rows_loaded"],
            "complete": gold_summary["complete"],
            "duration_seconds": summary["duration_seconds"],
        },
    )
    return summary
