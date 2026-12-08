"""Shared pytest fixtures."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import pytest

from cnpj_pipeline.config import Settings
from cnpj_pipeline.download import ingest_bronze
from cnpj_pipeline.gold import run_gold
from cnpj_pipeline.sample import build_sample, generate_sample
from cnpj_pipeline.silver import run_silver

MANAGED_ENV = (
    "DATA_DIR",
    "SOURCE_MODE",
    "CNPJ_BASE_URL",
    "CNPJ_MIRROR_URLS",
    "CNPJ_MIRROR_USER",
    "CNPJ_MIRROR_PASSWORD",
    "SOURCE_DIR",
    "PARTITIONS",
    "FORCE_DOWNLOAD",
    "HTTP_TIMEOUT",
    "DUCKDB_MEMORY_LIMIT",
    "DUCKDB_THREADS",
    "DUCKDB_TEMP_DIR",
    "REJECT_RATIO_LIMIT",
    "LOG_FORMAT",
    "DATABASE_URL",
    "PGHOST",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
)


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name in MANAGED_ENV:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.fixture
def settings(tmp_path: Path, clean_env: pytest.MonkeyPatch) -> Settings:
    return Settings.from_env(
        env_file=None,
        data_dir=tmp_path / "data",
        source_mode="local",
        source_dir=tmp_path / "incoming",
        partitions=(0,),
        force_download=True,
        pg_dsn="postgresql://cnpj:cnpj@localhost:5432/cnpj",
        run_id="test-run",
    )


@pytest.fixture
def prepared(
    settings: Settings,
) -> tuple[Settings, dict[str, Any], dict[str, Any]]:
    """Run bronze, silver and gold on the synthetic sample."""

    settings.ensure_directories()
    generate_sample(settings)
    sample = build_sample()
    for dataset in ("empresas", "socios", "estabelecimentos"):
        ingest_bronze(settings, dataset, 0)
    run_silver(settings, 0)
    summary = run_gold(settings, 0)
    return settings, sample, summary


def read_parquet(path: Path) -> list[dict[str, Any]]:
    """Read a Parquet file into a list of dictionaries using DuckDB."""

    with duckdb.connect() as connection:
        cursor = connection.execute("SELECT * FROM read_parquet(?)", [str(path)])
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
