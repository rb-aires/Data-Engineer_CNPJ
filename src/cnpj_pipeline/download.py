"""Bronze ingestion: download, validate and extract the raw ZIP files."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from .config import DATASET_FILENAMES, DATASETS, Settings
from .logging import get_logger
from .utils import CHUNK_SIZE, sha256_file, write_json_atomic

logger = get_logger(__name__)

MAX_ATTEMPTS = 3


class SourceError(RuntimeError):
    """Raised when a source cannot be read or downloaded."""


def candidate_urls(settings: Settings, filename: str) -> list[str]:
    """Return the ordered list of URLs for a given source file."""

    if settings.source_mode == "remote":
        return [f"{settings.base_url}/{filename}"]
    if settings.source_mode == "mirror":
        return [f"{base}/{filename}" for base in settings.mirror_urls]
    raise SourceError("candidate_urls is only valid for remote or mirror modes")


def _http_download(settings: Settings, url: str, destination: Path) -> dict[str, Any]:
    """Download one URL with basic retry/resume support."""

    destination.parent.mkdir(parents=True, exist_ok=True)
    part_path = destination.with_suffix(destination.suffix + ".part")

    auth = None
    if settings.mirror_user is not None:
        auth = httpx.BasicAuth(settings.mirror_user, settings.mirror_password or "")

    timeout = httpx.Timeout(
        connect=30.0,
        read=settings.http_timeout,
        write=30.0,
        pool=30.0,
    )

    last_error: Exception | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            existing = part_path.stat().st_size if part_path.exists() else 0
            headers = {"Range": f"bytes={existing}-"} if existing else {}
            with (
                httpx.Client(
                    follow_redirects=True,
                    timeout=timeout,
                    auth=auth,
                    headers={
                        "User-Agent": "cnpj-pipeline/0.1 (+https://github.com/rb-aires/Data-Engineer_CNPJ)"
                    },
                ) as client,
                client.stream("GET", url, headers=headers) as response,
            ):
                if response.status_code == 416 and existing:
                    # The partial file may already be complete.
                    os.replace(part_path, destination)
                    return {
                        "source_url": url,
                        "http_status": response.status_code,
                        "etag": response.headers.get("etag"),
                        "last_modified": response.headers.get("last-modified"),
                        "content_type": response.headers.get("content-type"),
                        "content_length": response.headers.get("content-length"),
                    }
                response.raise_for_status()
                append = existing > 0 and response.status_code == 206
                mode = "ab" if append else "wb"
                with part_path.open(mode) as handle:
                    for chunk in response.iter_bytes(CHUNK_SIZE):
                        handle.write(chunk)
                metadata = {
                    "source_url": url,
                    "http_status": response.status_code,
                    "etag": response.headers.get("etag"),
                    "last_modified": response.headers.get("last-modified"),
                    "content_type": response.headers.get("content-type"),
                    "content_length": response.headers.get("content-length"),
                }
                os.replace(part_path, destination)
                return metadata
        except (httpx.HTTPError, OSError) as exc:
            last_error = exc
            logger.warning(
                "download attempt failed",
                extra={"source_url": url, "attempt": attempt, "error": str(exc)},
            )
            if attempt < MAX_ATTEMPTS:
                time.sleep(2**attempt)

    raise SourceError(f"Could not download {url}: {last_error}")


def _local_copy(settings: Settings, filename: str, destination: Path) -> dict[str, Any]:
    source = settings.source_dir / filename
    if not source.is_file():
        raise SourceError(
            f"Local source not found: {source}. Place {filename} in {settings.source_dir}."
        )

    destination.parent.mkdir(parents=True, exist_ok=True)
    part_path = destination.with_suffix(destination.suffix + ".part")
    if source.resolve() != destination.resolve():
        shutil.copyfile(source, part_path)
        os.replace(part_path, destination)
    return {
        "source_url": source.resolve().as_uri(),
        "http_status": None,
        "etag": None,
        "last_modified": datetime.fromtimestamp(source.stat().st_mtime, tz=UTC).isoformat(),
        "content_type": "application/zip",
        "content_length": str(source.stat().st_size),
    }


def download_zip(settings: Settings, dataset: str, partition: int) -> tuple[Path, dict[str, Any]]:
    """Ensure that the bronze ZIP exists and return its path plus source metadata."""

    filename = DATASET_FILENAMES[dataset].format(p=partition)
    destination = settings.bronze_zip_path(dataset, partition)

    if settings.source_mode == "local":
        metadata = _local_copy(settings, filename, destination)
        return destination, metadata

    errors: list[str] = []
    for url in candidate_urls(settings, filename):
        try:
            logger.info(
                "downloading source",
                extra={"dataset": dataset, "partition": partition, "source_url": url},
            )
            metadata = _http_download(settings, url, destination)
            return destination, metadata
        except SourceError as exc:
            errors.append(str(exc))
            logger.warning(
                "source failed, trying next candidate",
                extra={"dataset": dataset, "partition": partition, "error": str(exc)},
            )

    raise SourceError(f"All source candidates failed for {filename}: " + " | ".join(errors))


def extract_member(zip_path: Path, csv_path: Path) -> dict[str, Any]:
    """Extract the single data member from a ZIP, preserving raw bytes."""

    csv_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = csv_path.with_suffix(csv_path.suffix + ".part")

    try:
        with zipfile.ZipFile(zip_path) as archive:
            members = [item for item in archive.infolist() if not item.is_dir()]
            if not members:
                raise SourceError(f"ZIP has no files: {zip_path}")
            if len(members) > 1:
                logger.warning(
                    "ZIP contains multiple members; using the first",
                    extra={"zip_path": str(zip_path), "members": [m.filename for m in members]},
                )
            member = members[0]
            digest = hashlib.sha256()
            with archive.open(member) as source, part_path.open("wb") as destination:
                for chunk in iter(lambda: source.read(CHUNK_SIZE), b""):
                    destination.write(chunk)
                    digest.update(chunk)
            os.replace(part_path, csv_path)
            return {
                "member_name": member.filename,
                "member_bytes": member.file_size,
                "csv_sha256": digest.hexdigest(),
                "csv_bytes": csv_path.stat().st_size,
            }
    except zipfile.BadZipFile as exc:
        raise SourceError(f"Invalid ZIP file: {zip_path}") from exc


def ingest_bronze(settings: Settings, dataset: str, partition: int) -> dict[str, Any]:
    """Download (if needed), extract and manifest one dataset/partition."""

    zip_path = settings.bronze_zip_path(dataset, partition)
    csv_path = settings.bronze_csv_path(dataset, partition)
    manifest_path = settings.bronze_manifest_path(dataset, partition)

    if (
        manifest_path.is_file()
        and zip_path.is_file()
        and csv_path.is_file()
        and not settings.force_download
    ):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        logger.info(
            "bronze artifact already present; skipping",
            extra={"dataset": dataset, "partition": partition},
        )
        return manifest

    zip_path, source_metadata = download_zip(settings, dataset, partition)
    extraction = extract_member(zip_path, csv_path)

    manifest = {
        "dataset": dataset,
        "partition": partition,
        "filename": DATASET_FILENAMES[dataset].format(p=partition),
        "zip_path": str(zip_path),
        "csv_path": str(csv_path),
        "zip_bytes": zip_path.stat().st_size,
        "zip_sha256": sha256_file(zip_path),
        "ingested_at": datetime.now(tz=UTC).isoformat(),
        "run_id": settings.run_id,
        "pipeline_version": settings.version,
        "source_mode": settings.source_mode,
        **source_metadata,
        **extraction,
    }
    write_json_atomic(manifest_path, manifest)
    logger.info(
        "bronze artifact ingested",
        extra={
            "dataset": dataset,
            "partition": partition,
            "rows": manifest.get("rows"),
            "member_name": manifest["member_name"],
        },
    )
    return manifest


def update_manifest_rows(settings: Settings, dataset: str, partition: int, rows: int) -> None:
    manifest_path = settings.bronze_manifest_path(dataset, partition)
    if not manifest_path.is_file():
        return
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["rows"] = rows
    manifest["row_counted_at"] = datetime.now(tz=UTC).isoformat()
    write_json_atomic(manifest_path, manifest)


def ingest_all_bronze(settings: Settings) -> list[dict[str, Any]]:
    manifests: list[dict[str, Any]] = []
    for partition in settings.partitions:
        for dataset in DATASETS:
            manifests.append(ingest_bronze(settings, dataset, partition))
    return manifests
