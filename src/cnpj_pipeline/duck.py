"""DuckDB session helpers and Parquet/CSV writers."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb

from .config import Settings
from .utils import sql_literal


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB session with the configured limits."""

    settings.duckdb_temp_dir.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute(f"SET memory_limit = {sql_literal(settings.duckdb_memory_limit)}")
    connection.execute(f"SET temp_directory = {sql_literal(settings.duckdb_temp_dir)}")
    connection.execute(f"SET threads = {int(settings.duckdb_threads)}")
    connection.execute("SET preserve_insertion_order = false")
    return connection


def count(connection: duckdb.DuckDBPyConnection, query: str) -> int:
    """Run a scalar count query and return it as an integer."""

    row = connection.execute(query).fetchone()
    return int(row[0]) if row and row[0] is not None else 0


def _copy_atomic(
    connection: duckdb.DuckDBPyConnection, query: str, path: Path, options: str
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    connection.execute(f"COPY ({query}) TO {sql_literal(temporary)} ({options})")
    os.replace(temporary, path)


def copy_parquet(connection: duckdb.DuckDBPyConnection, query: str, path: Path) -> None:
    """Write a query to a ZSTD-compressed Parquet file atomically."""

    _copy_atomic(connection, query, path, "FORMAT PARQUET, COMPRESSION ZSTD")


def copy_csv(connection: duckdb.DuckDBPyConnection, query: str, path: Path) -> None:
    """Write a query to a CSV file (with header) atomically."""

    _copy_atomic(connection, query, path, "FORMAT CSV, HEADER true")
