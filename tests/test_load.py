"""Integration tests for the PostgreSQL serving layer.

They are skipped unless ``CNPJ_TEST_DATABASE_URL`` points at a disposable
database. GitHub Actions provisions one; locally you can start it with::

    docker compose up -d db

and then export::

    CNPJ_TEST_DATABASE_URL=postgresql://cnpj:cnpj@localhost:5432/cnpj
"""

from __future__ import annotations

import os
from dataclasses import replace
from typing import Any

import psycopg
import pytest

from cnpj_pipeline.config import Settings
from cnpj_pipeline.download import ingest_bronze
from cnpj_pipeline.gold import run_gold
from cnpj_pipeline.load import DatabaseError, ensure_schema, run_load, verify
from cnpj_pipeline.sample import generate_sample
from cnpj_pipeline.silver import run_silver

DATABASE_URL = os.environ.get("CNPJ_TEST_DATABASE_URL")

pytestmark = pytest.mark.integration

if not DATABASE_URL:
    pytest.skip(
        "CNPJ_TEST_DATABASE_URL is not set; skipping PostgreSQL integration tests",
        allow_module_level=True,
    )


def _prepare(settings: Settings) -> dict[str, Any]:
    settings.ensure_directories()
    sample = generate_sample(settings)
    for dataset in ("empresas", "socios"):
        ingest_bronze(settings, dataset, 0)
    run_silver(settings, 0)
    run_gold(settings)
    return sample


def test_load_replaces_table_and_is_repeatable(settings: Settings) -> None:
    settings = replace(settings, pg_dsn=DATABASE_URL, run_id="integration-load-1")
    sample = _prepare(settings)

    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        ensure_schema(connection)
        connection.execute("TRUNCATE gold.empresa_socios")

    first = run_load(settings)
    assert first["rows_loaded"] == sample["expected"]["gold_rows"]

    stats = verify(settings)
    assert stats["total_rows"] == sample["expected"]["gold_rows"]
    assert stats["doc_alvo_true"] == sample["expected"]["doc_alvo_true"]
    assert stats["flag_socio_estrangeiro_true"] == sample["expected"]["flag_socio_estrangeiro_true"]
    assert stats["last_run"]["status"] == "success"

    second_settings = replace(settings, run_id="integration-load-2")
    second = run_load(second_settings)
    assert second["rows_loaded"] == first["rows_loaded"]
    stats = verify(second_settings)
    assert stats["total_rows"] == sample["expected"]["gold_rows"]

    with psycopg.connect(DATABASE_URL) as connection:
        columns = connection.execute(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = 'gold' AND table_name = 'vw_empresa_socios'
            ORDER BY ordinal_position
            """
        ).fetchall()
        assert columns == [
            ("cnpj_basico", "character varying"),
            ("qtde_socios", "integer"),
            ("flag_socio_estrangeiro", "boolean"),
            ("doc_alvo", "boolean"),
        ]


def test_partial_load_cannot_replace_complete_table(settings: Settings) -> None:
    settings = replace(settings, pg_dsn=DATABASE_URL, run_id="integration-guard-1")
    _prepare(settings)
    with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
        ensure_schema(connection)
        connection.execute(
            """
            INSERT INTO ops.load_runs
                (run_id, pipeline_version, status, partitions, complete, finished_at)
            VALUES ('integration-complete-marker', '0.1.0', 'success', '0,1,2,3,4,5,6,7,8,9',
                    true, now())
            ON CONFLICT (run_id) DO UPDATE SET complete = true, status = 'success',
                finished_at = now()
            """
        )

    with pytest.raises(DatabaseError, match="refusing to replace"):
        run_load(replace(settings, run_id="integration-guard-2"))

    refused = verify(settings)
    assert refused["last_run"]["status"] == "failed"

    allowed = run_load(replace(settings, run_id="integration-guard-3"), allow_partial=True)
    assert allowed["complete"] is False
    assert verify(replace(settings, run_id="integration-guard-3"))["table_is_complete"] is False
