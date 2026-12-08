"""End-to-end tests for the local medallion pipeline (no database, no network)."""

from __future__ import annotations

from typing import Any

import duckdb
import pytest

from cnpj_pipeline.config import Settings
from cnpj_pipeline.download import ingest_bronze
from cnpj_pipeline.gold import run_gold
from cnpj_pipeline.pipeline import run_bronze
from cnpj_pipeline.sample import build_sample, generate_sample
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
    assert settings.bronze_csv_path("estabelecimentos", 0).is_file()
    manifest = settings.bronze_manifest_path("estabelecimentos", 0)
    assert manifest.is_file()
    import json

    payload = json.loads(manifest.read_text(encoding="utf-8"))
    assert payload["member_name"].endswith(".ESTABELE")
    assert payload["rows"] == len(sample["rows"]["estabelecimentos"])
    assert payload["zip_sha256"]
    assert payload["csv_sha256"]


def test_silver_rejects_and_normalization(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, sample, _ = prepared
    expected = sample["expected"]

    empresas_rejected = read_parquet(settings.silver_rejected_path("empresas", 0))
    socios_rejected = read_parquet(settings.silver_rejected_path("socios", 0))
    establishments_rejected = read_parquet(settings.silver_rejected_path("estabelecimentos", 0))
    assert len(empresas_rejected) == expected["rejected"]["empresas"]
    assert len(socios_rejected) == expected["rejected"]["socios"]
    assert len(establishments_rejected) == expected["rejected"]["estabelecimentos"]

    empresas = {
        row["cnpj"]: row for row in read_parquet(settings.silver_parquet_path("empresas", 0))
    }
    assert empresas["00000001"]["capital_social"] == pytest.approx(1234.56)
    assert isinstance(empresas["00000001"]["cod_porte"], str)
    assert empresas["00000001"]["cod_porte"] == "03"
    assert empresas["00000002"]["razao_social"] == 'EMPRESA "BETA" SERVICOS LTDA'

    socios = read_parquet(settings.silver_parquet_path("socios", 0))
    for row in socios:
        assert len(row["documento_socio"]) == 14, row
        if row["tipo_socio"] == 3:
            assert row["documento_socio"] == "99999999999999"
        elif "*" in row["documento_socio_raw"]:
            assert row["documento_socio"].endswith("**")
    assert any("*" in row["documento_socio_raw"] for row in socios)
    assert any(row["tipo_socio"] == 3 for row in socios)

    # The duplicated partner row must be removed before gold aggregation.
    assert len(socios) == len(sample["rows"]["socios"]) - 2
    for row in socios:
        assert len(row["cnpj"]) == 8
        assert row["cnpj"].isalnum()


def test_silver_quality_report(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, sample, _ = prepared
    import json

    report = json.loads(settings.quality_report_path(0).read_text(encoding="utf-8"))
    assert report["datasets"]["socios"]["duplicates_removed"] == 1
    assert report["referential"]["estabelecimentos_without_empresa"] == len(
        sample["expected"]["orphan_cnpjs"]
    )
    assert report["thresholds"]["reject_ratio_limit"] == 0.01


def test_gold_matches_expected_contract(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, sample, summary = prepared
    expected = sample["expected"]
    rows = read_parquet(settings.gold_parquet_path(0))
    assert len(rows) == expected["gold_rows"]
    assert summary["rows"] == expected["gold_rows"]
    assert summary["orphans"] == 1
    assert summary["doc_alvo_true"] == expected["doc_alvo_true"]
    assert summary["flag_socio_estrangeiro_true"] == expected["flag_socio_estrangeiro_true"]

    by_cnpj = {row["cnpj"]: row for row in rows}
    assert set(by_cnpj) == set(expected["gold"])
    for cnpj, expected_row in expected["gold"].items():
        actual = by_cnpj[cnpj]
        assert len(cnpj) == 14
        assert actual["qtde_socios"] == expected_row["qtde_socios"]
        assert actual["flag_socio_estrangeiro"] == expected_row["flag_socio_estrangeiro"]
        assert actual["doc_alvo"] == expected_row["doc_alvo"]
        assert actual["source_partition"] == 0


def test_gold_branch_inheritance_and_orphans(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, sample, _ = prepared
    rows = read_parquet(settings.gold_parquet_path(0))
    expected = sample["expected"]

    # Every establishment of a company root inherits the same root-level values.
    by_root: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        by_root.setdefault(row["cnpj"][:8], []).append(row)
    for root_rows in by_root.values():
        assert len({item["qtde_socios"] for item in root_rows}) == 1
        assert len({item["flag_socio_estrangeiro"] for item in root_rows}) == 1
        assert len({item["doc_alvo"] for item in root_rows}) == 1

    # An establishment whose company root is missing never reaches gold.
    orphan = expected["orphan_cnpjs"][0]
    assert orphan not in {row["cnpj"] for row in rows}
    orphans = read_parquet(settings.gold_orphans_path(0))
    assert [item["cnpj"] for item in orphans] == expected["orphan_cnpjs"]

    # doc_alvo is exactly porte 03 with more than one partner.
    for row in rows:
        model = expected["gold"][row["cnpj"]]
        assert row["doc_alvo"] == model["doc_alvo"]
        if row["doc_alvo"]:
            assert row["qtde_socios"] > 1


def test_pipeline_is_rerunnable(prepared: tuple[Settings, dict[str, Any], dict[str, Any]]) -> None:
    settings, _, first_summary = prepared
    run_silver(settings, 0)
    second_summary = run_gold(settings, 0)
    assert second_summary["rows"] == first_summary["rows"]
    assert second_summary["doc_alvo_true"] == first_summary["doc_alvo_true"]
    rows = read_parquet(settings.gold_parquet_path(0))
    assert len(rows) == len({row["cnpj"] for row in rows})


def test_run_bronze_skips_existing_artifacts(
    settings: Settings,
) -> None:
    from dataclasses import replace

    settings.ensure_directories()
    generate_sample(settings)
    first = run_bronze(settings)
    second = run_bronze(replace(settings, force_download=False))
    assert len(first) == 3
    assert len(second) == 3
    for manifest in second:
        assert manifest["partition"] == 0
    assert second[0]["ingested_at"] == first[0]["ingested_at"]


def test_missing_bronze_fails(
    settings: Settings,
) -> None:
    settings.ensure_directories()
    with pytest.raises(FileNotFoundError):
        run_silver(settings, 0)


def test_duplicate_full_cnpj_is_rejected(
    settings: Settings,
) -> None:
    settings.ensure_directories()
    generate_sample(settings)
    # Duplicate the first establishment row in the local source ZIP.
    import csv
    import io
    import zipfile

    source = settings.source_dir / "Estabelecimentos0.zip"
    with zipfile.ZipFile(source) as archive:
        member = archive.infolist()[0]
        text = archive.read(member).decode("latin-1")
    rows = list(csv.reader(io.StringIO(text), delimiter=";"))
    duplicate = ";".join(f'"{value}"' for value in rows[0])
    content = text + duplicate + "\r\n"
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr(member.filename, content.encode("latin-1"))

    for dataset in ("empresas", "socios", "estabelecimentos"):
        ingest_bronze(settings, dataset, 0)
    with pytest.raises(QualityError, match="duplicated full CNPJs"):
        run_silver(settings, 0)


def test_gold_requires_silver(settings: Settings) -> None:
    settings.ensure_directories()
    with pytest.raises(FileNotFoundError):
        run_gold(settings, 0)


def test_cnpj_columns_are_strings(settings: Settings) -> None:
    settings.ensure_directories()
    generate_sample(settings)
    for dataset in ("empresas", "socios", "estabelecimentos"):
        ingest_bronze(settings, dataset, 0)
    run_silver(settings, 0)
    with duckdb.connect() as connection:
        parquet_type = connection.execute(
            "SELECT typeof(cnpj) FROM read_parquet(?) LIMIT 1",
            [str(settings.silver_parquet_path("estabelecimentos", 0))],
        ).fetchone()
        assert parquet_type == ("VARCHAR",)
