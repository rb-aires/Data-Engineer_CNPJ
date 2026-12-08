"""Tests for bronze ZIP handling."""

from __future__ import annotations

import zipfile
from pathlib import Path

import pytest

from cnpj_pipeline.download import SourceError, extract_member


def test_extract_member_ignores_member_name(tmp_path: Path) -> None:
    zip_path = tmp_path / "input.zip"
    payload = '"00000001";"ALFA";"2062";"49";"10,00";"01";""\r\n'.encode("latin-1")
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("K3241.K03200Y0.D30513.EMPRECSV", payload)

    csv_path = tmp_path / "extracted" / "empresas.csv"
    metadata = extract_member(zip_path, csv_path)
    assert metadata["member_name"] == "K3241.K03200Y0.D30513.EMPRECSV"
    assert metadata["member_bytes"] == len(payload)
    assert csv_path.read_bytes() == payload
    assert metadata["csv_sha256"]


def test_extract_member_rejects_invalid_zip(tmp_path: Path) -> None:
    zip_path = tmp_path / "broken.zip"
    zip_path.write_bytes(b"not a zip")
    with pytest.raises(SourceError, match="Invalid ZIP"):
        extract_member(zip_path, tmp_path / "out.csv")


def test_extract_member_rejects_empty_zip(tmp_path: Path) -> None:
    zip_path = tmp_path / "empty.zip"
    with zipfile.ZipFile(zip_path, "w"):
        pass
    with pytest.raises(SourceError, match="no files"):
        extract_member(zip_path, tmp_path / "out.csv")
