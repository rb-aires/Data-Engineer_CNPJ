"""Tests for enterprise-level insights (no database, no network)."""

from __future__ import annotations

import csv
import json
from typing import Any

import pytest

from cnpj_pipeline.config import Settings
from cnpj_pipeline.insights import InsightsError, compute_metrics, run_insights

from .conftest import read_parquet


def test_metrics_count_distinct_roots(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, _, _ = prepared
    gold = read_parquet(settings.gold_parquet_path(0))

    roots: dict[str, dict[str, bool]] = {}
    for row in gold:
        root = row["cnpj"][:8]
        entry = roots.setdefault(root, {"foreign": False, "doc": False})
        entry["foreign"] |= bool(row["flag_socio_estrangeiro"])
        entry["doc"] |= bool(row["doc_alvo"])

    metrics = compute_metrics(settings)
    assert metrics["enterprises"] == len(roots)
    assert metrics["establishments"] == len(gold)
    assert metrics["with_foreign_partner"]["count"] == sum(e["foreign"] for e in roots.values())
    assert metrics["doc_alvo_true"]["count"] == sum(e["doc"] for e in roots.values())
    assert metrics["without_foreign_partner"]["count"] + metrics["with_foreign_partner"][
        "count"
    ] == len(roots)


def test_percentages_are_consistent(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]],
) -> None:
    settings, _, _ = prepared
    metrics = compute_metrics(settings)
    total = metrics["enterprises"]
    doc = metrics["doc_alvo_true"]
    assert doc["percent"] == pytest.approx(100.0 * doc["count"] / total, abs=0.01)
    assert metrics["doc_alvo_true"]["count"] + metrics["doc_alvo_false"]["count"] == total
    assert metrics["doc_alvo_percent_of_epp"] == pytest.approx(
        100.0 * doc["count"] / metrics["epp_enterprises"], abs=0.01
    )


def test_run_insights_writes_reports(
    prepared: tuple[Settings, dict[str, Any], dict[str, Any]], tmp_path: Any
) -> None:
    pytest.importorskip("matplotlib")
    settings, _, _ = prepared
    result = run_insights(settings, output_dir=tmp_path / "reports")

    payload = json.loads((tmp_path / "reports" / "insights.json").read_text(encoding="utf-8"))
    assert payload["enterprises"] == result["enterprises"]

    with (tmp_path / "reports" / "insights.csv").open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["metric"] == "enterprises"

    for name in ("international_partners.png", "doc_alvo.png"):
        image = tmp_path / "reports" / name
        assert image.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


def test_insights_without_gold_fails(settings: Settings) -> None:
    settings.ensure_directories()
    with pytest.raises(InsightsError, match="No gold data"):
        compute_metrics(settings)
