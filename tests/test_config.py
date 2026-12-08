"""Unit tests for configuration parsing and path resolution."""

from __future__ import annotations

from pathlib import Path

import pytest

from cnpj_pipeline.config import ConfigError, Settings, parse_partitions


def test_parse_partitions_single() -> None:
    assert parse_partitions("0") == (0,)


def test_parse_partitions_list_deduplicates() -> None:
    assert parse_partitions(" 0, 1,0, 9 ") == (0, 1, 9)


def test_parse_partitions_all() -> None:
    assert parse_partitions("all") == tuple(range(10))


@pytest.mark.parametrize("value", ["", " ", "10", "-1", "a", "0,,x"])
def test_parse_partitions_invalid(value: str) -> None:
    with pytest.raises(ConfigError):
        parse_partitions(value)


def test_mirror_mode_requires_url(clean_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="CNPJ_MIRROR_URLS"):
        Settings.from_env(
            env_file=None,
            data_dir=tmp_path / "data",
            source_mode="mirror",
            partitions="0",
        )


def test_settings_paths_and_defaults(clean_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
    settings = Settings.from_env(
        env_file=None,
        data_dir=tmp_path / "data",
        source_mode="local",
        source_dir=tmp_path / "incoming",
        partitions="2,3",
    )
    assert settings.partitions == (2, 3)
    assert settings.duckdb_temp_dir == tmp_path / "data" / "_duckdb_tmp"
    assert settings.bronze_zip_path("empresas", 2).name == "Empresas2.zip"
    assert settings.gold_parquet_path(3).name == "empresa_socios.parquet"
    assert settings.source_dir == tmp_path / "incoming"


def test_env_file_is_loaded(clean_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
    env_file = tmp_path / "test.env"
    env_file.write_text(
        "SOURCE_MODE=mirror\n"
        "CNPJ_MIRROR_URLS=https://example.invalid/2023-05/\n"
        "PARTITIONS=0,1\n"
        "DATA_DIR=" + str(tmp_path / "from-env") + "\n",
        encoding="utf-8",
    )
    settings = Settings.from_env(env_file=env_file)
    assert settings.source_mode == "mirror"
    assert settings.mirror_urls == ("https://example.invalid/2023-05",)
    assert settings.partitions == (0, 1)
    assert settings.data_dir == (tmp_path / "from-env").resolve()


def test_dsn_from_pg_variables(clean_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
    clean_env.setenv("PGHOST", "db")
    clean_env.setenv("PGPORT", "5433")
    clean_env.setenv("PGDATABASE", "warehouse")
    clean_env.setenv("PGUSER", "user")
    clean_env.setenv("PGPASSWORD", "secret")
    settings = Settings.from_env(
        env_file=None,
        data_dir=tmp_path / "data",
        partitions="0",
    )
    assert settings.pg_dsn == "postgresql://user:secret@db:5433/warehouse"
