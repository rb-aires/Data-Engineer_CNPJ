"""Gold serving layer: idempotent, transactional loads into PostgreSQL."""

from __future__ import annotations

import time
from importlib import resources
from typing import Any

import psycopg

from .config import Settings
from .logging import get_logger
from .utils import CHUNK_SIZE

logger = get_logger(__name__)


class DatabaseError(RuntimeError):
    """Raised when the serving database is unreachable or invalid."""


_STAGING_DDL = """
CREATE TEMP TABLE stage_gold (
    cnpj                   VARCHAR(14) NOT NULL,
    qtde_socios            INTEGER NOT NULL,
    flag_socio_estrangeiro BOOLEAN NOT NULL,
    doc_alvo               BOOLEAN NOT NULL,
    source_partition       SMALLINT NOT NULL
) ON COMMIT DROP
"""

_COPY_SQL = """
COPY stage_gold (cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo, source_partition)
FROM STDIN WITH (FORMAT csv, HEADER true)
"""

_UPSERT_SQL = """
INSERT INTO gold.empresa_socios (
    cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo, source_partition
)
SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo, source_partition
FROM stage_gold
ON CONFLICT (cnpj) DO UPDATE SET
    qtde_socios = EXCLUDED.qtde_socios,
    flag_socio_estrangeiro = EXCLUDED.flag_socio_estrangeiro,
    doc_alvo = EXCLUDED.doc_alvo,
    source_partition = EXCLUDED.source_partition,
    updated_at = now()
"""


def schema_sql() -> str:
    """Return the bundled schema DDL."""

    return resources.files("cnpj_pipeline").joinpath("sql/schema.sql").read_text(encoding="utf-8")


def _execute_script(connection: psycopg.Connection[Any], script: str) -> None:
    """Execute a semicolon-separated DDL script without parameters."""

    for statement in script.split(";"):
        statement = statement.strip()
        if statement:
            connection.execute(statement)


def wait_for_database(dsn: str, *, timeout: float = 90.0, interval: float = 2.0) -> None:
    """Block until PostgreSQL accepts connections or raise DatabaseError."""

    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(dsn, connect_timeout=5) as connection:
                connection.execute("SELECT 1")
            return
        except psycopg.OperationalError as exc:
            last_error = exc
            logger.info("waiting for PostgreSQL", extra={"stage": "load"})
            time.sleep(interval)
    raise DatabaseError(f"PostgreSQL did not become ready in {timeout:.0f}s: {last_error}")


def ensure_schema(connection: psycopg.Connection[Any]) -> None:
    """Apply the idempotent serving schema."""

    _execute_script(connection, schema_sql())


def _start_run(settings: Settings) -> None:
    partitions = ",".join(str(item) for item in settings.partitions)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as connection:
        connection.execute(
            """
            INSERT INTO ops.load_runs (run_id, pipeline_version, status, partitions)
            VALUES (%s, %s, 'running', %s)
            ON CONFLICT (run_id) DO UPDATE SET
                status = 'running',
                partitions = EXCLUDED.partitions,
                rows_loaded = 0,
                started_at = now(),
                finished_at = NULL,
                error = NULL
            """,
            (settings.run_id, settings.version, partitions),
        )


def _finish_run(settings: Settings, status: str, rows_loaded: int, error: str | None) -> None:
    with psycopg.connect(settings.pg_dsn, autocommit=True) as connection:
        connection.execute(
            """
            UPDATE ops.load_runs
            SET status = %s, rows_loaded = %s, finished_at = now(), error = %s
            WHERE run_id = %s
            """,
            (status, rows_loaded, error, settings.run_id),
        )


def _load_partition(settings: Settings, partition: int) -> dict[str, Any]:
    csv_path = settings.gold_csv_path(partition)
    if not csv_path.is_file():
        raise FileNotFoundError(f"Gold CSV not found: {csv_path}")

    with psycopg.connect(settings.pg_dsn) as connection, connection.transaction():
        # Serialize concurrent loaders; the lock is released at commit/rollback.
        connection.execute(
            "SELECT pg_advisory_xact_lock(hashtext(%s))",
            ("cnpj_pipeline_gold_load",),
        )
        deleted = connection.execute(
            "DELETE FROM gold.empresa_socios WHERE source_partition = %s",
            (partition,),
        ).rowcount

        connection.execute(_STAGING_DDL)
        with (
            connection.cursor() as cursor,
            cursor.copy(_COPY_SQL) as copy,
            csv_path.open("rb") as handle,
        ):
            while chunk := handle.read(CHUNK_SIZE):
                copy.write(chunk)

        loaded = connection.execute(_UPSERT_SQL).rowcount
        connection.execute(
            """
                INSERT INTO ops.partition_loads (run_id, partition, rows_deleted, rows_loaded)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (run_id, partition) DO UPDATE SET
                    rows_deleted = EXCLUDED.rows_deleted,
                    rows_loaded = EXCLUDED.rows_loaded,
                    loaded_at = now()
                """,
            (settings.run_id, partition, deleted, loaded),
        )

    stats = {"partition": partition, "rows_deleted": deleted, "rows_loaded": loaded}
    logger.info(
        "partition loaded into PostgreSQL",
        extra={"stage": "load", "partition": partition, **stats},
    )
    return stats


def run_load(settings: Settings) -> dict[str, Any]:
    """Load every configured gold partition transactionally and idempotently."""

    wait_for_database(settings.pg_dsn)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as connection:
        ensure_schema(connection)
    _start_run(settings)

    rows_loaded = 0
    partitions: list[dict[str, Any]] = []
    try:
        for partition in settings.partitions:
            stats = _load_partition(settings, partition)
            partitions.append(stats)
            rows_loaded += int(stats["rows_loaded"])
    except Exception as exc:
        try:
            _finish_run(settings, "failed", rows_loaded, str(exc)[:4000])
        except psycopg.Error:
            logger.exception("could not record the failed load run", extra={"stage": "load"})
        raise
    _finish_run(settings, "success", rows_loaded, None)
    return {
        "run_id": settings.run_id,
        "rows_loaded": rows_loaded,
        "partitions": partitions,
    }


def verify(settings: Settings) -> dict[str, Any]:
    """Return serving-layer statistics used by the ``verify`` command."""

    try:
        connection = psycopg.connect(settings.pg_dsn)
    except psycopg.OperationalError as exc:
        raise DatabaseError(f"Could not connect to PostgreSQL: {exc}") from exc

    with connection:
        try:
            row = connection.execute(
                """
                SELECT
                    count(*) AS total_rows,
                    count(*) FILTER (WHERE doc_alvo) AS doc_alvo_true,
                    count(*) FILTER (WHERE flag_socio_estrangeiro) AS estrangeiro_true,
                    count(DISTINCT source_partition) AS partitions,
                    max(updated_at) AS last_update
                FROM gold.empresa_socios
                """
            ).fetchone()
            per_partition = connection.execute(
                """
                SELECT source_partition, count(*)
                FROM gold.empresa_socios
                GROUP BY source_partition
                ORDER BY source_partition
                """
            ).fetchall()
            sample = connection.execute(
                """
                SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo
                FROM gold.vw_empresa_socios
                ORDER BY cnpj
                LIMIT 5
                """
            ).fetchall()
            last_run = connection.execute(
                """
                SELECT run_id, status, rows_loaded, started_at, finished_at
                FROM ops.load_runs
                ORDER BY started_at DESC
                LIMIT 1
                """
            ).fetchone()
        except psycopg.errors.UndefinedTable as exc:
            raise DatabaseError(
                "Serving schema not found. Run `cnpj-pipeline load` (or `cnpj-pipeline run`) first."
            ) from exc

    return {
        "total_rows": row[0],
        "doc_alvo_true": row[1],
        "flag_socio_estrangeiro_true": row[2],
        "partitions": row[3],
        "last_update": row[4].isoformat() if row[4] else None,
        "rows_per_partition": {str(partition): count for partition, count in per_partition},
        "sample": [
            {
                "cnpj": item[0],
                "qtde_socios": item[1],
                "flag_socio_estrangeiro": item[2],
                "doc_alvo": item[3],
            }
            for item in sample
        ],
        "last_run": {
            "run_id": last_run[0],
            "status": last_run[1],
            "rows_loaded": last_run[2],
            "started_at": last_run[3].isoformat() if last_run[3] else None,
            "finished_at": last_run[4].isoformat() if last_run[4] else None,
        }
        if last_run
        else None,
    }
