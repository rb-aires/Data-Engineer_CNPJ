"""Regression tests for the raw CSV encoding handling (no database, no network)."""

from __future__ import annotations

from pathlib import Path

from cnpj_pipeline.config import Settings
from cnpj_pipeline.duck import connect
from cnpj_pipeline.silver import _load_raw_table, transcode_to_utf8

# Two rows as they appear in the official files: an accented Latin-1 letter, a NUL
# byte, and a byte in the C1 control range that DuckDB's Latin-1 reader rejects.
RAW_ROWS = b'"1";"COL\xd4NIA";"x\x00y"\n"2";"A\x8fB";"z"\n'
COLUMNS = ("codigo", "nome", "valor")


def test_transcode_keeps_latin1_letters_and_counts_repairs(tmp_path: Path) -> None:
    source = tmp_path / "raw.csv"
    target = tmp_path / "utf8.csv"
    source.write_bytes(RAW_ROWS)

    stats = transcode_to_utf8(source, target)

    assert stats == {"nul_bytes_removed": 1, "c1_control_bytes": 1}
    assert target.read_text(encoding="utf-8") == '"1";"COLÔNIA";"xy"\n"2";"A\x8fB";"z"\n'


def test_load_raw_table_reads_repaired_file(settings: Settings) -> None:
    settings.ensure_directories()
    bronze_csv = settings.bronze_csv_path("socios", 0)
    bronze_csv.parent.mkdir(parents=True, exist_ok=True)
    bronze_csv.write_bytes(RAW_ROWS)

    connection = connect(settings)
    try:
        stats = _load_raw_table(connection, settings, "socios", 0, COLUMNS, "raw_socios")
        rows = connection.execute(
            "SELECT codigo, nome, valor FROM raw_socios ORDER BY codigo"
        ).fetchall()
    finally:
        connection.close()

    assert stats["nul_bytes_removed"] == 1
    assert rows == [("1", "COLÔNIA", "xy"), ("2", "A\x8fB", "z")]
    assert not (settings.duckdb_temp_dir / "socios-p0.utf8.csv").exists()
