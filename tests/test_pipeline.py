"""End-to-end tests for the local medallion pipeline (no database, no network)."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import duckdb
import pytest

from cnpj_pipeline.config import Settings
from cnpj_pipeline.download import ingest_bronze
from cnpj_pipeline.gold import run_gold
from cnpj_pipeline.pipeline import run_bronze
from cnpj_pipeline.sample import GOLD_MEMBER_NAMES, _write_zip, build_sample, generate_sample
from cnpj_pipeline.silver import QualityError, run_silver

from .conftest import read_parquet


def test_sample_is_deterministic() -> None:
    first = build_sample()
    second = build_sample()
    assert first["rows"] == second["rows"]
    assert first["expected"] == second["expected"]
    assert first["expected"]["gold_rows"] > 100
    assert first["expected"]["doc_alvo_true"] > 0
    assert first["expected"]["flag_socio_estrangeiro_true"] > 0


def test_bronze_manifest_and_member_names(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, sample, _ = prepared
    assert not settings.bronze_csv_path("estabelecimentos", 0).exists()
    manifest = settings.bronze_manifest_path("socios", 0)
    assert manifest.is_file()
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    assert payload["member_name"].endswith(".SOCIOCSV")
    assert payload["rows"] == len(sample["rows"]["socios"])
    assert payload["zip_sha256"]
    assert payload["csv_sha256"]


def test_silver_rejects_and_normalization(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, sample, _ = prepared
    expected = sample["expected"]

    empresas_rejected = read_parquet(settings.silver_rejected_path("empresas", 0))
    socios_rejected = read_parquet(settings.silver_rejected_path("socios", 0))
    assert len(empresas_rejected) == expected["rejected"]["empresas"]
    assert len(socios_rejected) == expected["rejected"]["socios"]

    empresas = {
        row["cnpj"]: row for row in read_parquet(settings.silver_parquet_path("empresas", 0))
    }
    assert empresas["00000001"]["capital_social"] == pytest.approx(1234.56)
    assert empresas["00000001"]["cod_porte"] == "03"
    assert empresas["00000002"]["razao_social"] == 'EMPRESA "BETA" SERVICOS LTDA'

    socios = read_parquet(settings.silver_parquet_path("socios", 0))
    for row in socios:
        assert len(row["documento_socio"]) == 14, row
        if row["tipo_socio"] == 3:
            assert row["documento_socio"] == "99999999999999"
        elif "*" in row["documento_socio_raw"]:
            assert row["documento_socio"].endswith("**")
    assert any(row["tipo_socio"] == 3 for row in socios)

    # The duplicated partner row must be removed before gold aggregation.
    assert len(socios) == len(sample["rows"]["socios"]) - 2
    for row in socios:
        assert len(row["cnpj"]) == 8
        assert row["cnpj"].isalnum()


def test_silver_quality_report(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, _, _ = prepared
    report = json.loads(settings.quality_report_path(0).read_text(encoding="utf-8"))
    assert report["datasets"]["socios"]["duplicates_removed"] == 1
    assert "referential" not in report
    assert report["thresholds"]["reject_ratio_limit"] == 0.01


def test_gold_matches_expected_contract(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, sample, summary = prepared
    expected = sample["expected"]
    rows = read_parquet(settings.gold_parquet_path)
    assert len(rows) == expected["gold_rows"]
    assert summary["companies"] == expected["gold_rows"]
    assert summary["orphan_socios"] == expected["orphan_socios"]
    assert summary["doc_alvo_true"] == expected["doc_alvo_true"]
    assert summary["flag_socio_estrangeiro_true"] == expected["flag_socio_estrangeiro_true"]
    assert summary["complete"] is False

    by_root = {row["cnpj_basico"]: row for row in rows}
    assert set(by_root) == set(expected["gold"])
    for root, expected_row in expected["gold"].items():
        assert len(root) == 8
        actual = by_root[root]
        assert actual["qtde_socios"] == expected_row["qtde_socios"]
        assert actual["flag_socio_estrangeiro"] == expected_row["flag_socio_estrangeiro"]
        assert actual["doc_alvo"] == expected_row["doc_alvo"]


def test_doc_alvo_rule(prepared: tuple[Settings, dict[str, Any], dict[str, Any]]) -> None:
    settings, _, _ = prepared
    for row in read_parquet(settings.gold_parquet_path):
        assert row["doc_alvo"] == (row["cod_porte"] == "03" and row["qtde_socios"] > 1)


def test_pipeline_is_rerunnable(prepared: tuple[Settings, dict[str, Any], dict[str, Any]]) -> None:
    settings, _, first_summary = prepared
    run_silver(settings, 0)
    second_summary = run_gold(settings)
    assert second_summary["companies"] == first_summary["companies"]
    assert second_summary["doc_alvo_true"] == first_summary["doc_alvo_true"]
    rows = read_parquet(settings.gold_parquet_path)
    assert len(rows) == len({row["cnpj_basico"] for row in rows})


def test_gold_combines_partitions(settings: Settings) -> None:
    """A partner row in one partition must count for a company in another partition."""

    settings.ensure_directories()
    generate_sample(settings)
    for dataset in ("empresas", "socios"):
        ingest_bronze(settings, dataset, 0)
    run_silver(settings, 0)

    # Partition 1 holds one more partner for company 00000001, whose Empresas row
    # lives in partition 0, and a company with no partners.
    _write_zip(
        settings.source_dir / "Empresas1.zip",
        GOLD_MEMBER_NAMES["empresas"],
        [["00000900", "EMPRESA NOVA", "2062", "49", "1,00", "03", ""]],
    )
    _write_zip(
        settings.source_dir / "Socios1.zip",
        GOLD_MEMBER_NAMES["socios"],
        [["00000001", "2", "SOCIO EXTRA", "***111111**", "49", "20200101", "", "", "", "00", ""]],
    )
    combined = replace(settings, partitions=(0, 1))
    for dataset in ("empresas", "socios"):
        ingest_bronze(combined, dataset, 1)
    run_silver(combined, 1)
    summary = run_gold(combined)

    assert summary["complete"] is False
    rows = {row["cnpj_basico"]: row for row in read_parquet(settings.gold_parquet_path)}
    assert rows["00000001"]["qtde_socios"] == 2
    assert rows["00000900"]["qtde_socios"] == 0


def test_run_bronze_skips_existing_artifacts(
    settings: Settings,
) -> None:
    settings.ensure_directories()
    generate_sample(settings)
    first = run_bronze(settings)
    second = run_bronze(replace(settings, force_download=False))
    assert len(first) == 2
    assert len(second) == 2
    for manifest in second:
        assert manifest["partition"] == 0
    assert second[0]["ingested_at"] == first[0]["ingested_at"]


def test_missing_bronze_fails(
    settings: Settings,
) -> None:
    settings.ensure_directories()
    with pytest.raises(FileNotFoundError):
        run_silver(settings, 0)


def test_duplicate_company_root_is_rejected(
    settings: Settings,
) -> None:
    """A company root repeated inside one Empresas partition stops the run."""

    settings.ensure_directories()
    generate_sample(settings)
    import csv
    import io
    import zipfile

    source = settings.source_dir / "Empresas0.zip"
    with zipfile.ZipFile(source) as archive:
        member = archive.infolist()[0]
        text = archive.read(member).decode("latin-1")
    first_row = next(csv.reader(io.StringIO(text), delimiter=";"))
    duplicate = ";".join(f'"{value}"' for value in first_row)
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr(member.filename, (text + duplicate + "\r\n").encode("latin-1"))

    for dataset in ("empresas", "socios"):
        ingest_bronze(settings, dataset, 0)
    with pytest.raises(QualityError, match="duplicated CNPJ roots"):
        run_silver(settings, 0)


def test_gold_requires_silver(settings: Settings) -> None:
    settings.ensure_directories()
    with pytest.raises(FileNotFoundError):
        run_gold(settings)


def test_cnpj_columns_are_strings(settings: Settings) -> None:
    settings.ensure_directories()
    generate_sample(settings)
    for dataset in ("empresas", "socios"):
        ingest_bronze(settings, dataset, 0)
    run_silver(settings, 0)
    with duckdb.connect() as connection:
        parquet_type = connection.execute(
            "SELECT typeof(cnpj) FROM read_parquet(?) LIMIT 1",
            [str(settings.silver_parquet_path("socios", 0))],
        ).fetchone()
        assert parquet_type == ("VARCHAR",)


def _write_silver_stub(path: Path, select_sql: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as connection:
        connection.execute(f"COPY ({select_sql}) TO '{path}' (FORMAT PARQUET)")


def test_complete_build_reports_orphans_without_failing(settings: Settings) -> None:
    """A complete build reports orphan partner rows and still produces gold."""

    settings.ensure_directories()
    complete_settings = replace(settings, partitions=tuple(range(10)))
    for partition in range(10):
        empresas = (
            "SELECT * FROM (VALUES ('0000000" + str(partition) + "', '03')) AS t(cnpj, cod_porte)"
            if partition < 9
            else "SELECT * FROM (VALUES ('00000100', '01')) AS t(cnpj, cod_porte)"
        )
        socios = (
            "SELECT * FROM (VALUES ('0000000" + str(partition) + "', 2)) AS t(cnpj, tipo_socio)"
            if partition < 9
            else "SELECT * FROM (VALUES ('99999999', 2)) AS t(cnpj, tipo_socio)"
        )
        _write_silver_stub(complete_settings.silver_parquet_path("empresas", partition), empresas)
        _write_silver_stub(complete_settings.silver_parquet_path("socios", partition), socios)

    summary = run_gold(complete_settings)

    assert summary["complete"] is True
    assert summary["companies"] == 10
    assert summary["orphan_socios"] == 1
    assert summary["orphan_ratio_above_limit"] is True
    assert summary["orphan_ratio"] == pytest.approx(0.1)
    assert complete_settings.gold_parquet_path.is_file()
