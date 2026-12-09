"""Gold serving layer: transactional full replacement of the PostgreSQL table."""

from __future__ import annotations

import json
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
    cnpj_basico            VARCHAR(8) NOT NULL,
    cod_porte              VARCHAR(2) NOT NULL,
    qtde_socios            INTEGER NOT NULL,
    flag_socio_estrangeiro BOOLEAN NOT NULL,
    doc_alvo               BOOLEAN NOT NULL
) ON COMMIT DROP
"""

_COPY_SQL = """
COPY stage_gold (cnpj_basico, cod_porte, qtde_socios, flag_socio_estrangeiro, doc_alvo)
FROM STDIN WITH (FORMAT csv, HEADER true)
"""

_INSERT_SQL = """
INSERT INTO gold.empresa_socios (
    cnpj_basico, cod_porte, qtde_socios, flag_socio_estrangeiro, doc_alvo
)
SELECT cnpj_basico, cod_porte, qtde_socios, flag_socio_estrangeiro, doc_alvo
FROM stage_gold
"""

_LAST_COMPLETE_SQL = """
SELECT complete FROM ops.load_runs
WHERE status = 'success'
ORDER BY finished_at DESC NULLS LAST
LIMIT 1
"""


def replacement_allowed(
    previous_complete: bool | None, complete: bool, allow_partial: bool
) -> bool:
    """Decide whether a load may replace the serving table.

    A partial dataset must never replace a complete one unless the operator asks
    for it explicitly. A missing or unknown previous state allows the load.
    """

    return complete or allow_partial or previous_complete is not True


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


def gold_is_complete(settings: Settings) -> bool:
    """Read the completeness flag written by the gold stage."""

    path = settings.gold_summary_path
    if not path.is_file():
        raise FileNotFoundError(f"Gold summary not found: {path}; run the gold stage first")
    return bool(json.loads(path.read_text(encoding="utf-8"))["complete"])


def check_replacement(settings: Settings, complete: bool, allow_partial: bool) -> None:
    """Fail fast, before heavy work, when a partial load would replace a complete table."""

    wait_for_database(settings.pg_dsn)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as connection:
        ensure_schema(connection)
        previous = _previous_complete(connection)
    if not replacement_allowed(previous, complete, allow_partial):
        raise DatabaseError(_refusal_message())


def _refusal_message() -> str:
    return (
        "refusing to replace the complete serving table with a partial dataset; "
        "run all partitions (--all) or pass --allow-partial to override"
    )


def _previous_complete(connection: psycopg.Connection[Any]) -> bool | None:
    row = connection.execute(_LAST_COMPLETE_SQL).fetchone()
    return None if row is None else row[0]


def _start_run(settings: Settings, complete: bool) -> None:
    partitions = ",".join(str(item) for item in settings.partitions)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as connection:
        connection.execute(
            """
            INSERT INTO ops.load_runs (run_id, pipeline_version, status, partitions, complete)
            VALUES (%s, %s, 'running', %s, %s)
            ON CONFLICT (run_id) DO UPDATE SET
                status = 'running',
                partitions = EXCLUDED.partitions,
                complete = EXCLUDED.complete,
                rows_loaded = 0,
                started_at = now(),
                finished_at = NULL,
                error = NULL
            """,
            (settings.run_id, settings.version, partitions, complete),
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


def _replace_gold(settings: Settings, complete: bool, allow_partial: bool) -> dict[str, int]:
    csv_path = settings.gold_csv_path
    if not csv_path.is_file():
        raise FileNotFoundError(f"Gold CSV not found: {csv_path}; run the gold stage first")

    with psycopg.connect(settings.pg_dsn) as connection, connection.transaction():
        # Serialize concurrent loaders; the lock is released at commit/rollback.
        connection.execute(
            "SELECT pg_advisory_xact_lock(hashtext(%s))",
            ("cnpj_pipeline_gold_load",),
        )
        if not replacement_allowed(_previous_complete(connection), complete, allow_partial):
            raise DatabaseError(_refusal_message())

        connection.execute(_STAGING_DDL)
        with (
            connection.cursor() as cursor,
            cursor.copy(_COPY_SQL) as copy,
            csv_path.open("rb") as handle,
        ):
            while chunk := handle.read(CHUNK_SIZE):
                copy.write(chunk)

        deleted = connection.execute("SELECT count(*) FROM gold.empresa_socios").fetchone()[0]
        connection.execute("TRUNCATE gold.empresa_socios")
        loaded = connection.execute(_INSERT_SQL).rowcount

    return {"rows_deleted": deleted, "rows_loaded": loaded}


def run_load(settings: Settings, allow_partial: bool = False) -> dict[str, Any]:
    """Replace the serving table with the current gold dataset, atomically."""

    complete = gold_is_complete(settings)
    _start_run(settings, complete)

    try:
        check_replacement(settings, complete, allow_partial)
        stats = _replace_gold(settings, complete, allow_partial)
    except Exception as exc:
        try:
            _finish_run(settings, "failed", 0, str(exc)[:4000])
        except psycopg.Error:
            logger.exception("could not record the failed load run", extra={"stage": "load"})
        raise
    _finish_run(settings, "success", stats["rows_loaded"], None)
    logger.info(
        "gold table loaded into PostgreSQL",
        extra={"stage": "load", "complete": complete, **stats},
    )
    return {"run_id": settings.run_id, "complete": complete, **stats}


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
                    max(updated_at) AS last_update
                FROM gold.empresa_socios
                """
            ).fetchone()
            sample = connection.execute(
                """
                SELECT cnpj_basico, qtde_socios, flag_socio_estrangeiro, doc_alvo
                FROM gold.vw_empresa_socios
                ORDER BY cnpj_basico
                LIMIT 5
                """
            ).fetchall()
            last_run = connection.execute(
                """
                SELECT run_id, status, rows_loaded, started_at, finished_at, complete, partitions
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
        "last_update": row[3].isoformat() if row[3] else None,
        "table_is_complete": last_run[5] if last_run else None,
        "sample": [
            {
                "cnpj_basico": item[0],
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
            "complete": last_run[5],
            "partitions": last_run[6],
        }
        if last_run
        else None,
    }
