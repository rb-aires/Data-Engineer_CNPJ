"""Tests for company-level insights (no database, no network)."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pytest

from cnpj_pipeline.config import Settings
from cnpj_pipeline.insights import InsightsError, compute_metrics, run_insights

from .conftest import read_parquet


def test_metrics_match_gold_rows(prepared: tuple[Settings, dict[str, Any], dict[str, Any]]) -> None:
    settings, _, _ = prepared
    gold = read_parquet(settings.gold_parquet_path)

    metrics = compute_metrics(settings)
    assert metrics["companies"] == len(gold)
    assert metrics["with_foreign_partner"]["count"] == sum(
        1 for row in gold if row["flag_socio_estrangeiro"]
    )
    assert metrics["doc_alvo_true"]["count"] == sum(1 for row in gold if row["doc_alvo"])
    assert metrics["epp_companies"] == sum(1 for row in gold if row["cod_porte"] == "03")
    assert metrics["complete"] is False


def test_percentages_are_consistent(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, _, _ = prepared
    metrics = compute_metrics(settings)
    total = metrics["companies"]
    doc = metrics["doc_alvo_true"]
    assert doc["percent"] == pytest.approx(100.0 * doc["count"] / total, abs=0.01)
    assert doc["count"] + metrics["doc_alvo_false"]["count"] == total
    assert metrics["doc_alvo_percent_of_epp"] == pytest.approx(
        100.0 * doc["count"] / metrics["epp_companies"], abs=0.01
    )


def test_run_insights_writes_reports(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]], tmp_path: Path
) -> None:
    pytest.importorskip("matplotlib")
    settings, _, _ = prepared
    result = run_insights(settings, output_dir=tmp_path / "reports")

    payload = json.loads((tmp_path / "reports" / "insights.json").read_text(encoding="utf-8"))
    assert payload["companies"] == result["companies"]

    with (tmp_path / "reports" / "insights.csv").open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["metric"] == "companies"

    for name in ("international_partners.png", "doc_alvo.png"):
        image = tmp_path / "reports" / name
        assert image.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


def test_insights_without_gold_fails(settings: Settings) -> None:
    settings.ensure_directories()
    with pytest.raises(InsightsError, match="No gold data"):
        compute_metrics(settings)
